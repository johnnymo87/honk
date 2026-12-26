use clap::{Args, Parser, Subcommand};
use honk::{Client, TailOpts, resolve_secret};
use std::io::stdout;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "honk", about = "CLI client for honk relay", version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Tail a session transcript in real time
    Tail(TailArgs),
    /// List sessions tracked by honkd
    List(ListArgs),
    /// Interactive ratatui TUI client for a goose session
    #[command(
        long_about = "Interactive ratatui TUI client for a goose session.\n\nSee docs/chat.md for key map, commands, shared session rules, and tmux configuration."
    )]
    Chat(ChatArgs),
    /// Register an existing session with pigeon so it gets a pigeon chat channel
    #[command(
        long_about = "Register an existing session with a pigeon daemon so it gets a pigeon chat channel (a Slack channel).\n\nhonk chat --new does this automatically when HONK_PIGEON_URL is set. Replies typed in the channel prompt the session; turns typed in honk chat appear there only when honkd's turn hook is enabled. pigeon is given the honkd secret so it can reach the session."
    )]
    Pigeon(PigeonCmdArgs),
    /// Run the swarm MCP server over stdio for goose
    #[command(name = "swarm-mcp")]
    SwarmMcp(SwarmMcpArgs),
    /// Start a goose session headlessly: tag, register with pigeon, prompt, detach
    #[command(long_about = LAUNCH_LONG_ABOUT)]
    Launch(LaunchArgs),
    /// Steer text into a session's currently running turn through honkd
    #[command(
        long_about = "Steer text into a session's currently running turn through honkd (ACP _goose/unstable/session/steer).\n\nAccepts either a native goose session id (e.g. 20261215_1) or a pigeon gse_… id (resolved via pigeon). Without --swarm-msg, returns once goose accepts the steer into the running turn's queue (goose injects it at the next tool/model boundary; if the turn ends before draining it, goose discards pending steers). With --swarm-msg <id>, stays attached briefly to confirm goose consumed the steer before dismissing the queued swarm message(s) in pigeon."
    )]
    Steer(SteerArgs),
}

const LAUNCH_LONG_ABOUT: &str = "\
Start a goose session headlessly, the goose analogue of opencode-launch.

Creates the session through honkd with swarm tools on, tags it in session-tags \
as goose:<id>, registers it with pigeon (a chat channel, notify on, honkd as \
its push endpoint, so swarm_send reaches it), submits the first prompt through \
pigeon (falling back to honkd directly on older pigeon daemons) so pigeon owns \
the launch turn and can steer swarm mail into it, and exits while the turn runs.

Auto-attach: after the prompt, unless opted out, spawns \
`oc-auto-attach [--tmux-session <name>] goose:<id>` in the background to open \
the session in a new tab running `honk chat <id>`. Opt out via `--no-attach` \
or `HONK_LAUNCH_NO_ATTACH` (truthy: 1, true, yes, on). Override the binary via \
`$HONK_AUTO_ATTACH_BIN` (default: `oc-auto-attach` on PATH). Output appends to \
/tmp/oc-auto-attach.log (override via $HONK_AUTO_ATTACH_LOG).

Tag: --tag <tag> wins. Without --tag the launching session's tag is inherited \
($OPENCODE_SESSION_ID, or goose:$AGENT_SESSION_ID); a launcher that is a \
stall-watch coordinator gives its program's tag, never its own \
'stall-watcher-runs'. --tag auto applies no tag.

Default model hook: when `--model` is omitted, checks `$HONK_DEFAULT_MODEL_CMD` \
(empty disables) or `$XDG_CONFIG_HOME/honk/default-model-cmd` \
(`~/.config/honk/default-model-cmd`). The hook is an executable path (not a \
shell command string), receives optional `--tag <lowercased-tag>` (or no args \
when untagged; working directory is unspecified) before `session/new`, and applies \
its first stdout line as the model. Hook failures warn on stderr and do not \
affect the exit code (the server default model is used instead).

Output: on stdout, exactly one line once a session exists:
  native=<goose id> gse=<pigeon id or -> tag=<tag or -> prompt=<ok|no|unknown>
Everything else goes to stderr. Put `--` before <dir> if the prompt may start \
with `-`, or pass `-` and the prompt on stdin.

Exit codes:
  0  launched: tagged as asked, registered, prompted, turn started
  1  no session was created (bad input, pigeon unreachable or refusing the \
token, tag undecidable, session-tags missing, honkd unreachable; a session/new \
timeout may still have created one, see `honk list`). No stdout line.
  2  usage error
  3  the session exists but a step failed (swarm, title, explicit model, \
tag, pigeon, prompt refused); the line says how far it got. A tag failure \
does not stop the launch: it may be prompt=ok with tag=-. A hook-resolved \
default model failure warns on stderr and does not affect the exit code, \
whereas explicit --model failure exits 3.
  4  as 3, but the prompt was sent and not seen to start (prompt=unknown): the \
turn may be running. Do not relaunch the same task.";

#[derive(Args, Debug)]
struct LaunchArgs {
    /// Working directory for the session
    dir: PathBuf,

    /// The first prompt; `-` reads it from stdin
    prompt: String,

    /// Tag the session in session-tags (goose:<id>); `auto` for no tag.
    /// Default: inherit the launching session's tag.
    #[arg(long, value_parser = honk::octags::parse_tag_arg)]
    tag: Option<honk::octags::TagArg>,

    /// Session title, set before the first prompt (also names the pigeon channel)
    #[arg(long)]
    title: Option<String>,

    /// Initial model for the session
    #[arg(long)]
    model: Option<String>,

    /// Thinking effort for the new session (goose session/set_config_option thinking_effort); default: goose-serve's GOOSE_THINKING_EFFORT
    #[arg(long, value_parser = ["off", "low", "medium", "high", "max"])]
    effort: Option<String>,

    /// pigeon daemon URL
    #[arg(
        long = "pigeon-url",
        default_value = "http://127.0.0.1:4731",
        env = "HONK_PIGEON_URL"
    )]
    pigeon_url: String,

    /// File holding pigeon's bearer token [default: /run/secrets/pigeon_daemon_auth_token, if it exists]
    #[arg(long = "pigeon-token-file", env = "HONK_PIGEON_TOKEN_FILE")]
    pigeon_token_file: Option<PathBuf>,

    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,

    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,

    /// Do not auto-attach (do not open a tab running honk chat)
    #[arg(long = "no-attach")]
    no_attach: bool,

    /// Target tmux session for auto-attach [default: nvim's session]
    #[arg(long = "tmux-session")]
    tmux_session: Option<String>,
}

#[derive(Args, Debug)]
struct SteerArgs {
    /// Session ID to steer (native goose id, e.g. 20261215_1, or pigeon gse_… id)
    session: String,

    /// Text to steer into the running turn; `-` reads it from stdin
    text: String,

    /// Queued swarm message id (`msg_…`) to dismiss in pigeon after steering
    /// (repeatable), so pigeon does not re-deliver it when the turn ends
    #[arg(long = "swarm-msg", value_name = "MSG_ID")]
    swarm_msg: Vec<String>,

    /// pigeon daemon URL (used when resolving a gse_… session id or with --swarm-msg)
    #[arg(
        long = "pigeon-url",
        default_value = "http://127.0.0.1:4731",
        env = "HONK_PIGEON_URL"
    )]
    pigeon_url: String,

    /// File holding pigeon's bearer token [default: /run/secrets/pigeon_daemon_auth_token, if it exists]
    #[arg(long = "pigeon-token-file", env = "HONK_PIGEON_TOKEN_FILE")]
    pigeon_token_file: Option<PathBuf>,

    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,

    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,
}

fn steer_opts(
    args: SteerArgs,
    read_stdin: impl FnOnce() -> std::io::Result<String>,
) -> anyhow::Result<honk::steer::SteerOpts> {
    let session = args.session.trim().to_string();
    if session.is_empty() {
        anyhow::bail!("session id is empty");
    }
    let text = if args.text == "-" {
        read_stdin().map_err(|e| anyhow::anyhow!("reading steer text from stdin: {e}"))?
    } else {
        args.text
    };
    if text.trim().is_empty() {
        anyhow::bail!("the steer text is empty");
    }
    let mut swarm_msgs = Vec::with_capacity(args.swarm_msg.len());
    for raw in args.swarm_msg {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            anyhow::bail!("--swarm-msg id is empty");
        }
        swarm_msgs.push(trimmed.to_string());
    }
    if swarm_msgs.len() > 100 {
        anyhow::bail!("at most 100 --swarm-msg ids may be passed at once");
    }
    let token_file = args.pigeon_token_file.or_else(|| {
        let p = PathBuf::from(DEFAULT_PIGEON_TOKEN_FILE);
        p.is_file().then_some(p)
    });
    let pigeon = honk::pigeon::PigeonSettings {
        url: args.pigeon_url,
        token_file,
    };
    let secret = resolve_secret(args.secret.as_deref())?;
    Ok(honk::steer::SteerOpts {
        session,
        text,
        honk_url: args.url,
        secret,
        pigeon,
        swarm_msgs,
        timeouts: honk::steer::SteerTimeouts::default(),
    })
}

/// Where cloudbox keeps pigeon's daemon token (honkd reads the same file). The
/// session variable naming it reaches login shells only, not goose's or
/// opencode's tool shells, which is where `honk launch` runs.
const DEFAULT_PIGEON_TOKEN_FILE: &str = "/run/secrets/pigeon_daemon_auth_token";

fn resolve_default_model_cmd_from(
    env_get: impl Fn(&str) -> Option<String>,
    is_file: impl Fn(&std::path::Path) -> bool,
) -> Option<PathBuf> {
    if let Some(val) = env_get("HONK_DEFAULT_MODEL_CMD") {
        let trimmed = val.trim();
        if trimmed.is_empty() {
            return None;
        }
        return Some(PathBuf::from(trimmed));
    }

    let candidate = if let Some(xdg) = env_get("XDG_CONFIG_HOME")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        PathBuf::from(xdg).join("honk/default-model-cmd")
    } else {
        let home = env_get("HOME")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;
        PathBuf::from(home).join(".config/honk/default-model-cmd")
    };

    is_file(&candidate).then_some(candidate)
}

fn launch_opts(
    args: LaunchArgs,
    env_get: impl Fn(&str) -> Option<String>,
    read_stdin: impl FnOnce() -> std::io::Result<String>,
) -> anyhow::Result<honk::launch::LaunchOpts> {
    let dir = args
        .dir
        .canonicalize()
        .map_err(|e| anyhow::anyhow!("invalid dir {}: {e}", args.dir.display()))?;
    if !dir.is_dir() {
        anyhow::bail!("{} is not a directory", dir.display());
    }
    let prompt = if args.prompt == "-" {
        read_stdin().map_err(|e| anyhow::anyhow!("reading the prompt from stdin: {e}"))?
    } else {
        args.prompt
    };
    if prompt.trim().is_empty() {
        anyhow::bail!("the prompt is empty");
    }
    let title = match args.title {
        Some(t) if t.trim().is_empty() => anyhow::bail!("--title is empty"),
        Some(t) => Some(t.trim().to_string()),
        None => None,
    };
    let model = match args.model {
        Some(m) if m.trim().is_empty() => anyhow::bail!("--model is empty"),
        Some(m) => Some(m.trim().to_string()),
        None => None,
    };
    let default_model_cmd = if model.is_none() {
        resolve_default_model_cmd_from(&env_get, |p| p.is_file())
    } else {
        None
    };
    let effort = match args.effort {
        Some(e) if e.trim().is_empty() => anyhow::bail!("--effort is empty"),
        Some(e) => Some(e.trim().to_string()),
        None => None,
    };
    let tag = match args.tag {
        None => honk::launch::TagRequest::Inherit,
        Some(honk::octags::TagArg::NoInherit) => honk::launch::TagRequest::Off,
        Some(honk::octags::TagArg::Explicit(t)) => honk::launch::TagRequest::Explicit(t),
    };
    let token_file = args.pigeon_token_file.or_else(|| {
        let p = PathBuf::from(DEFAULT_PIGEON_TOKEN_FILE);
        p.is_file().then_some(p)
    });
    let pigeon = honk::pigeon::PigeonSettings {
        url: args.pigeon_url,
        token_file,
    }
    .load()?;
    let secret = resolve_secret(args.secret.as_deref())?;
    let (attach, attach_skip_reason) = honk::launch::resolve_attach_from(
        args.no_attach,
        args.tmux_session,
        &env_get,
        honk::octags::on_path,
    );
    Ok(honk::launch::LaunchOpts {
        dir,
        prompt,
        title,
        model,
        default_model_cmd,
        effort,
        tag,
        launcher: honk::octags::resolve_launcher_from(&env_get),
        tags_bin: honk::octags::resolve_bin_from(&env_get, honk::octags::on_path),
        honk_url: args.url,
        secret,
        pigeon,
        timeouts: honk::launch::Timeouts::default(),
        attach,
        attach_skip_reason,
    })
}

async fn run_launch(args: LaunchArgs) -> i32 {
    let opts = match launch_opts(
        args,
        |k| std::env::var(k).ok(),
        || std::io::read_to_string(std::io::stdin()),
    ) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("honk launch: {e:#}");
            return honk::launch::EXIT_NOT_CREATED;
        }
    };
    match honk::launch::run(&opts).await {
        Ok(launched) => {
            println!("{}", launched.line());
            honk::launch::EXIT_OK
        }
        Err(e) => {
            let code = e.exit_code();
            match e {
                honk::launch::LaunchError::NotCreated(err) => {
                    eprintln!("honk launch: {err:#}");
                }
                honk::launch::LaunchError::Partial { launched, error } => {
                    println!("{}", launched.line());
                    eprintln!(
                        "honk launch: session {} created, but {error:#}",
                        launched.native
                    );
                }
            }
            code
        }
    }
}

/// Where the pigeon daemon is. Registration is off unless a URL is given.
#[derive(Args, Debug, Clone)]
struct PigeonArgs {
    /// pigeon daemon URL; when set, `chat --new` registers the session with it
    #[arg(long = "pigeon-url", env = "HONK_PIGEON_URL")]
    pigeon_url: Option<String>,

    /// File holding pigeon's bearer token, if the daemon requires one
    #[arg(long = "pigeon-token-file", env = "HONK_PIGEON_TOKEN_FILE")]
    pigeon_token_file: Option<PathBuf>,
}

impl PigeonArgs {
    fn settings(&self) -> Option<honk::pigeon::PigeonSettings> {
        let url = self.pigeon_url.as_deref()?.trim();
        if url.is_empty() {
            return None;
        }
        Some(honk::pigeon::PigeonSettings {
            url: url.to_string(),
            token_file: self.pigeon_token_file.clone(),
        })
    }
}

#[derive(Args, Debug)]
struct PigeonCmdArgs {
    /// Session ID to register
    session: String,

    /// Working directory to report, if honkd's session list does not include the session
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Register even if pigeon already has the session (overwrites pigeon's row,
    /// including the token of a session pigeon launched itself)
    #[arg(long)]
    force: bool,

    #[command(flatten)]
    pigeon: PigeonArgs,

    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,

    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,
}

#[derive(Args, Debug)]
struct SwarmMcpArgs {
    /// Owning goose session ID
    #[arg(long)]
    session: String,

    /// pigeon daemon URL
    #[arg(long, default_value = "http://127.0.0.1:4731", env = "HONK_PIGEON_URL")]
    pigeon_url: String,

    /// File holding pigeon's bearer token, if the daemon requires one
    #[arg(long, env = "HONK_PIGEON_TOKEN_FILE")]
    pigeon_token_file: Option<PathBuf>,

    /// honkd ACP URL
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    honk_url: String,

    /// File holding honkd's auth token
    #[arg(long, env = "HONK_SECRET_FILE")]
    honk_secret_file: Option<PathBuf>,
}

#[derive(Args, Debug)]
struct ChatArgs {
    /// Session ID to attach to
    #[arg(conflicts_with = "new", required_unless_present = "new")]
    session: Option<String>,

    /// Start a new session
    #[arg(long, conflicts_with = "session")]
    new: bool,

    /// Working directory for a new session
    #[arg(long, requires = "new")]
    cwd: Option<PathBuf>,

    /// Extensions to enable for a new session (repeatable)
    #[arg(long = "ext", requires = "new", conflicts_with = "session")]
    ext: Vec<String>,

    /// MCP servers to enable for a new session (repeatable, append '!' to confirm)
    #[arg(long = "mcp", requires = "new", conflicts_with = "session")]
    mcp: Vec<String>,

    /// Cap model calls per turn (positive integer)
    #[arg(long = "max-turns", env = "HONK_MAX_TURNS", value_parser = parse_max_turns)]
    max_turns: Option<u32>,

    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,

    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,

    /// Do not register a new session with pigeon, even if HONK_PIGEON_URL is set
    #[arg(long = "no-pigeon")]
    no_pigeon: bool,

    /// Do not enable the swarm MCP server by default on a new session (sends _meta.honk.swarm: false)
    #[arg(long = "no-swarm")]
    no_swarm: bool,

    /// Tag the new session in oc-tags as goose:<id> (like opencode-launch --tag).
    /// Inherits the launching session's tag by default if set; pass --tag <tag>
    /// to set explicitly, or --tag auto to opt out of inheritance. Runs
    /// $HONK_OC_TAGS_BIN or oc-tags.
    #[arg(long, requires = "new", conflicts_with = "session", value_parser = honk::octags::parse_tag_arg)]
    tag: Option<honk::octags::TagArg>,

    /// Initial model for a new session
    #[arg(long, requires = "new", conflicts_with = "session")]
    model: Option<String>,

    #[command(flatten)]
    pigeon: PigeonArgs,
}

#[derive(Args, Debug)]
struct TailArgs {
    /// Session ID to tail
    session: String,
    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,
    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,
    /// Agent text only (suppresses tool lines, markers, user lines).
    /// Note: on first attach to an existing session, prints the entire session's
    /// agent text (not just the last turn).
    #[arg(long)]
    text_only: bool,
    /// Include thought blocks in output
    #[arg(long)]
    thoughts: bool,
    /// Exit once an active turn finishes.
    /// If the session is idle at attach, waits for the next turn to start and finish before exiting.
    #[arg(long)]
    exit_on_turn_end: bool,
}

#[derive(Args, Debug)]
struct ListArgs {
    /// Filter sessions by working directory
    #[arg(long)]
    cwd: Option<PathBuf>,

    /// Maximum number of matching sessions to return (stops paginating early)
    #[arg(long, value_parser = parse_list_limit)]
    limit: Option<usize>,

    /// Only return sessions with activity within this duration (e.g. 48h, 7d, 2w; stops paginating early)
    #[arg(long, value_parser = honk::client::parse_duration_secs)]
    since: Option<u64>,

    /// Exclude archived sessions
    #[arg(long)]
    no_archived: bool,

    /// Only return these comma-separated session IDs in list order (newest first).
    /// Stops paginating once all are found; pair with --since to bound scans if an ID may not exist.
    #[arg(long, value_name = "ID,...")]
    ids: Option<String>,

    /// Print one JSON array instead of text lines. Each object has sessionId,
    /// title, cwd, held, running, updatedAt, lastMessageAt, archivedAt,
    /// sessionType, hasRecipe, pendingRequests and lastError (unknown values are null).
    #[arg(long)]
    json: bool,

    /// honkd WebSocket or HTTP endpoint
    #[arg(long, default_value = "http://127.0.0.1:4280/acp", env = "HONK_URL")]
    url: String,
    /// Secret auth token (defaults to $HONK_SECRET or state file)
    #[arg(long)]
    secret: Option<String>,
}

fn parse_list_limit(s: &str) -> Result<usize, String> {
    let n: usize = s
        .parse()
        .map_err(|_| format!("invalid --limit `{s}`: must be an integer >= 1"))?;
    if n < 1 {
        return Err(format!("invalid --limit `{s}`: must be >= 1"));
    }
    Ok(n)
}

fn parse_max_turns(s: &str) -> Result<u32, String> {
    let n: u32 = s
        .parse()
        .map_err(|_| format!("invalid --max-turns `{s}`: must be an integer >= 1"))?;
    if n < 1 {
        return Err(format!("invalid --max-turns `{s}`: must be >= 1"));
    }
    Ok(n)
}

fn resolve_list_cwd(p: &std::path::Path) -> String {
    if let Ok(canon) = p.canonicalize() {
        canon.to_string_lossy().to_string()
    } else {
        p.to_string_lossy().to_string()
    }
}

fn resolve_chat_target(args: &ChatArgs) -> anyhow::Result<honk::chat::driver::Target> {
    if args.new {
        if let Some(m) = &args.model
            && m.trim().is_empty()
        {
            anyhow::bail!("--model is empty");
        }
        let cwd = match &args.cwd {
            Some(c) => c
                .canonicalize()
                .map_err(|e| anyhow::anyhow!("invalid --cwd: {}", e))?,
            None => std::env::current_dir()?.canonicalize()?,
        };
        let extensions = if args.ext.is_empty() {
            None
        } else {
            Some(args.ext.clone())
        };
        let mcp = if args.mcp.is_empty() {
            None
        } else {
            let (names, confirm) = honk::swarm_mcp::parse_enable_names(&args.mcp)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            Some(honk::chat::driver::McpLaunchConfig { names, confirm })
        };
        Ok(honk::chat::driver::Target::New {
            cwd,
            extensions,
            mcp,
        })
    } else {
        if !args.ext.is_empty() {
            anyhow::bail!("--ext requires --new");
        }
        if !args.mcp.is_empty() {
            anyhow::bail!("--mcp requires --new");
        }
        if args.model.is_some() {
            anyhow::bail!("--model requires --new");
        }
        Ok(honk::chat::driver::Target::Attach(
            args.session.clone().unwrap(),
        ))
    }
}

/// Only a session this invocation creates is registered: attaching to an
/// existing one would re-announce it on every attach (`honk pigeon` exists
/// for that).
fn chat_pigeon_settings(args: &ChatArgs) -> Option<honk::pigeon::PigeonSettings> {
    if args.new && !args.no_pigeon {
        args.pigeon.settings()
    } else {
        None
    }
}

/// Only a session this invocation creates is tagged; `--tag` requires `--new`.
fn chat_tag_settings(args: &ChatArgs) -> Option<honk::octags::TagAction> {
    chat_tag_settings_with_env(args, |k| std::env::var(k).ok())
}

fn chat_tag_settings_with_env(
    args: &ChatArgs,
    env_get: impl Fn(&str) -> Option<String>,
) -> Option<honk::octags::TagAction> {
    if !args.new {
        return None;
    }
    match &args.tag {
        Some(honk::octags::TagArg::Explicit(t)) => {
            let bin = env_get(honk::octags::BIN_ENV)
                .filter(|b| !b.is_empty())
                .unwrap_or_else(|| honk::octags::DEFAULT_BIN.to_string());
            Some(honk::octags::TagAction::Explicit(
                honk::octags::TagSettings {
                    tag: t.clone(),
                    bin,
                    timeout: honk::octags::DEFAULT_TIMEOUT,
                },
            ))
        }
        Some(honk::octags::TagArg::NoInherit) => None,
        None => {
            let launcher = honk::octags::resolve_launcher_from(&env_get)?;
            let custom_bin = env_get(honk::octags::BIN_ENV)
                .filter(|b| !b.is_empty())
                .is_some();
            let bin = env_get(honk::octags::BIN_ENV)
                .filter(|b| !b.is_empty())
                .unwrap_or_else(|| honk::octags::DEFAULT_BIN.to_string());
            Some(honk::octags::TagAction::Inherit(
                honk::octags::InheritSettings {
                    launcher,
                    bin,
                    custom_bin,
                    which_timeout: honk::octags::DEFAULT_WHICH_TIMEOUT,
                    set_timeout: honk::octags::DEFAULT_TIMEOUT,
                },
            ))
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Tail(args) => {
            let secret = resolve_secret(args.secret.as_deref())?;
            let opts = TailOpts {
                url: args.url,
                secret,
                session: args.session,
                text_only: args.text_only,
                thoughts: args.thoughts,
                exit_on_turn_end: args.exit_on_turn_end,
            };
            if let Err(e) = honk::run(opts, stdout()).await {
                if let Some(io_err) = e.downcast_ref::<std::io::Error>()
                    && io_err.kind() == std::io::ErrorKind::BrokenPipe
                {
                    std::process::exit(0);
                }
                return Err(e);
            }
        }
        Commands::List(args) => {
            let secret = resolve_secret(args.secret.as_deref())?;
            let mut client = Client::connect(&args.url, &secret).await?;
            let cwd = args.cwd.as_deref().map(resolve_list_cwd);
            let since_unix = args.since.map(|secs| {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                now.saturating_sub(secs.min(i64::MAX as u64) as i64)
            });
            let ids = args.ids.as_deref().map(|raw| {
                raw.split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect()
            });
            let opts = honk::ListOpts {
                cwd,
                limit: args.limit,
                since_unix,
                exclude_archived: args.no_archived,
                ids,
                ..Default::default()
            };
            let sessions = client.list_sessions_with(opts).await?;
            let lines = if args.json {
                vec![honk::client::sessions_json(&sessions)]
            } else {
                sessions.iter().map(|s| s.format_line()).collect()
            };
            let stdout = std::io::stdout();
            let mut handle = stdout.lock();
            use std::io::Write;
            for line in lines {
                if let Err(e) = writeln!(handle, "{line}") {
                    if e.kind() == std::io::ErrorKind::BrokenPipe {
                        std::process::exit(0);
                    }
                    return Err(e.into());
                }
            }
        }
        Commands::Chat(args) => {
            let secret = resolve_secret(args.secret.as_deref())?;
            let target = resolve_chat_target(&args)?;

            let session_id = match &target {
                honk::chat::driver::Target::Attach(id) => id.clone(),
                honk::chat::driver::Target::New { .. } => String::new(),
            };

            let pigeon = chat_pigeon_settings(&args);
            let tag = chat_tag_settings(&args);
            let trim_backend = honk::tui::app::TrimBackend::Honkd {
                url: args.url.clone(),
                secret: secret.clone(),
            };
            let mut opts = honk::chat::driver::DriverOpts::new(args.url, secret, target);
            opts.max_turns = args.max_turns;
            opts.pigeon = pigeon;
            opts.tag = tag;
            opts.no_swarm = args.no_swarm;
            opts.model = args.model.map(|m| m.trim().to_string());
            if args.new && opts.model.is_some() {
                opts.model_hold = honk::model_hold::resolve_settings();
            }
            let (handle, ui_rx) = honk::chat::driver::start(opts).await?;
            let mut app = honk::tui::App::new(session_id, handle.cmd_tx());
            app.trim_backend = trim_backend;
            honk::tui::app::run_app(app, ui_rx, handle).await?;
        }
        Commands::Pigeon(args) => {
            let Some(settings) = args.pigeon.settings() else {
                anyhow::bail!(
                    "no pigeon daemon configured: set HONK_PIGEON_URL or pass --pigeon-url"
                );
            };
            let cfg = settings.load()?;
            if !args.force
                && let Some(existing) = honk::pigeon::find_registered(&cfg, &args.session).await?
            {
                anyhow::bail!(
                    "pigeon already has session {} (as {existing}); pass --force to re-register it",
                    args.session
                );
            }
            let secret = resolve_secret(args.secret.as_deref())?;
            let endpoint = honk::pigeon::acp_endpoint(&args.url)?;
            let mut client = Client::connect(&args.url, &secret).await?;
            let listed = client
                .list_sessions()
                .await?
                .into_iter()
                .find(|s| s.session_id == args.session);
            let title = listed
                .as_ref()
                .map(|s| s.title.clone())
                .filter(|t| !t.is_empty());
            let cwd = match (&args.cwd, listed) {
                (Some(c), _) => resolve_list_cwd(c),
                (None, Some(s)) => s.cwd,
                (None, None) => anyhow::bail!(
                    "session {} is not in honkd's session list; pass --cwd to register it anyway",
                    args.session
                ),
            };
            let reg = honk::pigeon::Registration {
                goose_session_id: args.session,
                endpoint,
                auth_token: secret,
                cwd,
                title,
                reason: honk::pigeon::Reason::Existing,
            };
            let out = honk::pigeon::register(&cfg, &reg).await?;
            println!("{} (pigeon id {})", out.summary(), out.pigeon_session_id);
        }
        Commands::SwarmMcp(args) => {
            let config = honk::swarm_mcp::SwarmMcpServerConfig {
                session: args.session,
                pigeon_url: args.pigeon_url,
                pigeon_token_file: args.pigeon_token_file,
                honk_url: args.honk_url,
                honk_secret_file: args.honk_secret_file,
            };
            honk::swarm_mcp::run_stdio(config).await?;
        }
        Commands::Launch(args) => {
            let code = run_launch(args).await;
            use std::io::Write;
            let _ = std::io::stdout().flush();
            std::process::exit(code);
        }
        Commands::Steer(args) => {
            let opts = steer_opts(args, || std::io::read_to_string(std::io::stdin()))?;
            let outcome = honk::steer::run(&opts).await?;
            if !outcome.ack_not_found.is_empty() {
                eprintln!(
                    "honk steer: warning: pigeon did not find queued swarm message(s) {} (already delivered or unknown)",
                    outcome.ack_not_found.join(", ")
                );
            }
            if let Some(warn) = &outcome.ack_warning {
                eprintln!(
                    "honk steer: warning: steered session {}, but {warn}",
                    outcome.session_id
                );
            }
            println!("{}", outcome.line());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chat_target_nonexistent_cwd_errors() {
        let args = ChatArgs {
            session: None,
            new: true,
            cwd: Some(PathBuf::from("/nonexistent_path_xyz_123")),
            ext: vec![],
            mcp: vec![],
            max_turns: None,
            url: "http://127.0.0.1:4280/acp".into(),
            secret: None,
            no_pigeon: false,
            no_swarm: false,
            tag: None,
            model: None,
            pigeon: PigeonArgs {
                pigeon_url: None,
                pigeon_token_file: None,
            },
        };
        let err = resolve_chat_target(&args).unwrap_err();
        assert!(err.to_string().contains("invalid --cwd:"));
    }

    #[test]
    fn test_chat_target_existing_cwd_canonicalized() {
        let temp = tempfile::tempdir().unwrap();
        let args = ChatArgs {
            session: None,
            new: true,
            cwd: Some(temp.path().to_path_buf()),
            ext: vec!["dev".into()],
            mcp: vec![],
            max_turns: None,
            url: "http://127.0.0.1:4280/acp".into(),
            secret: None,
            no_pigeon: false,
            no_swarm: false,
            tag: None,
            model: None,
            pigeon: PigeonArgs {
                pigeon_url: None,
                pigeon_token_file: None,
            },
        };
        let target = resolve_chat_target(&args).unwrap();
        match target {
            honk::chat::driver::Target::New {
                cwd, extensions, ..
            } => {
                assert_eq!(cwd, temp.path().canonicalize().unwrap());
                assert_eq!(extensions, Some(vec!["dev".into()]));
            }
            _ => panic!("expected Target::New"),
        }
    }

    #[test]
    fn test_cli_parse_tag_flag() {
        let cli = Cli::try_parse_from(["honk", "chat", "--new", "--tag", "honk"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                let tag = chat_tag_settings(&args).expect("tag settings");
                match tag {
                    honk::octags::TagAction::Explicit(s) => assert_eq!(s.tag, "honk"),
                    _ => panic!("expected explicit tag"),
                }
            }
            _ => panic!("expected chat command"),
        }
        let cli = Cli::try_parse_from(["honk", "chat", "--new"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                // Without launcher in env, returns None
                let no_env = |_: &str| None;
                assert!(chat_tag_settings_with_env(&args, no_env).is_none());

                // With OPENCODE_SESSION_ID in env, inherits
                let opencode_env = |k: &str| match k {
                    honk::octags::OPENCODE_SESSION_ID_ENV => Some("ses_123".to_string()),
                    _ => None,
                };
                match chat_tag_settings_with_env(&args, opencode_env).unwrap() {
                    honk::octags::TagAction::Inherit(s) => assert_eq!(s.launcher, "ses_123"),
                    _ => panic!("expected inherit"),
                }

                // With AGENT_SESSION_ID in env, inherits with goose: prefix
                let goose_env = |k: &str| match k {
                    honk::octags::AGENT_SESSION_ID_ENV => Some("456".to_string()),
                    _ => None,
                };
                match chat_tag_settings_with_env(&args, goose_env).unwrap() {
                    honk::octags::TagAction::Inherit(s) => assert_eq!(s.launcher, "goose:456"),
                    _ => panic!("expected inherit"),
                }
            }
            _ => panic!("expected chat command"),
        }

        // Explicit tag wins over launcher env
        let cli = Cli::try_parse_from(["honk", "chat", "--new", "--tag", "honk"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                let env = |k: &str| match k {
                    honk::octags::OPENCODE_SESSION_ID_ENV => Some("ses_123".to_string()),
                    _ => None,
                };
                match chat_tag_settings_with_env(&args, env).unwrap() {
                    honk::octags::TagAction::Explicit(s) => assert_eq!(s.tag, "honk"),
                    _ => panic!("expected explicit"),
                }
            }
            _ => panic!("expected chat command"),
        }

        // --tag auto opts out even with launcher env
        let cli = Cli::try_parse_from(["honk", "chat", "--new", "--tag", "auto"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                let env = |k: &str| match k {
                    honk::octags::OPENCODE_SESSION_ID_ENV => Some("ses_123".to_string()),
                    _ => None,
                };
                assert!(chat_tag_settings_with_env(&args, env).is_none());
            }
            _ => panic!("expected chat command"),
        }

        // Attach never tags even with launcher env
        let cli = Cli::try_parse_from(["honk", "chat", "20261024_1"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                let env = |k: &str| match k {
                    honk::octags::OPENCODE_SESSION_ID_ENV => Some("ses_123".to_string()),
                    _ => None,
                };
                assert!(chat_tag_settings_with_env(&args, env).is_none());
            }
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_no_swarm_flag() {
        let cli = Cli::try_parse_from(["honk", "chat", "--new", "--no-swarm"]).unwrap();
        match cli.command {
            Commands::Chat(args) => assert!(args.no_swarm),
            _ => panic!("expected chat command"),
        }
        let cli = Cli::try_parse_from(["honk", "chat", "--new"]).unwrap();
        match cli.command {
            Commands::Chat(args) => assert!(!args.no_swarm),
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_tag_requires_new_and_a_valid_tag() {
        // Attaching does not tag: the session already has whatever tag it has.
        assert!(Cli::try_parse_from(["honk", "chat", "20261020_3", "--tag", "honk"]).is_err());
        assert!(Cli::try_parse_from(["honk", "chat", "--tag", "honk"]).is_err());
        // A bad tag is refused before any session exists.
        for bad in ["auto:x", "AUTO:x", "has space", "-x", ""] {
            assert!(
                Cli::try_parse_from(["honk", "chat", "--new", "--tag", bad]).is_err(),
                "{bad:?}"
            );
        }
        // Bare auto opts out.
        for auto in ["auto", "AUTO", "Auto"] {
            let cli = Cli::try_parse_from(["honk", "chat", "--new", "--tag", auto]).unwrap();
            match cli.command {
                Commands::Chat(args) => {
                    assert_eq!(args.tag, Some(honk::octags::TagArg::NoInherit));
                    assert!(chat_tag_settings(&args).is_none());
                }
                _ => panic!("expected chat command"),
            }
        }
    }

    #[test]
    fn test_cli_parse_mcp_flags() {
        let temp = tempfile::tempdir().unwrap();
        let cli = Cli::try_parse_from([
            "honk",
            "chat",
            "--new",
            "--cwd",
            temp.path().to_str().unwrap(),
            "--mcp",
            "slack-ro",
            "--mcp",
            "slack!",
        ])
        .unwrap();
        match cli.command {
            Commands::Chat(args) => {
                let target = resolve_chat_target(&args).unwrap();
                match target {
                    honk::chat::driver::Target::New { mcp, .. } => {
                        assert_eq!(
                            mcp,
                            Some(honk::chat::driver::McpLaunchConfig {
                                names: vec!["slack-ro".into(), "slack".into()],
                                confirm: vec!["slack".into()],
                            })
                        );
                    }
                    _ => panic!("expected Target::New"),
                }
            }
            _ => panic!("expected chat command"),
        }

        let cli2 =
            Cli::try_parse_from(["honk", "chat", "--new", "--mcp", "a!", "--mcp", "b"]).unwrap();
        match cli2.command {
            Commands::Chat(args) => {
                let target = resolve_chat_target(&args).unwrap();
                match target {
                    honk::chat::driver::Target::New { mcp, .. } => {
                        assert_eq!(
                            mcp,
                            Some(honk::chat::driver::McpLaunchConfig {
                                names: vec!["a".into(), "b".into()],
                                confirm: vec!["a".into()],
                            })
                        );
                    }
                    _ => panic!("expected Target::New"),
                }
            }
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_mcp_requires_new() {
        let res = Cli::try_parse_from(["honk", "chat", "ses_1", "--mcp", "slack-ro"]);
        assert!(res.is_err());
    }

    #[test]
    fn test_cli_parse_mcp_aligned_edge_cases() {
        let temp = tempfile::tempdir().unwrap();

        // "" is rejected
        let cli_empty = Cli::try_parse_from([
            "honk",
            "chat",
            "--new",
            "--cwd",
            temp.path().to_str().unwrap(),
            "--mcp",
            "",
        ])
        .unwrap();
        match cli_empty.command {
            Commands::Chat(args) => {
                assert!(resolve_chat_target(&args).is_err());
            }
            _ => panic!("expected chat command"),
        }

        // "!" is rejected
        let cli_bang = Cli::try_parse_from([
            "honk",
            "chat",
            "--new",
            "--cwd",
            temp.path().to_str().unwrap(),
            "--mcp",
            "!",
        ])
        .unwrap();
        match cli_bang.command {
            Commands::Chat(args) => {
                assert!(resolve_chat_target(&args).is_err());
            }
            _ => panic!("expected chat command"),
        }

        // "slack!!" confirms slack
        let cli_double_bang = Cli::try_parse_from([
            "honk",
            "chat",
            "--new",
            "--cwd",
            temp.path().to_str().unwrap(),
            "--mcp",
            "slack!!",
        ])
        .unwrap();
        match cli_double_bang.command {
            Commands::Chat(args) => {
                let target = resolve_chat_target(&args).unwrap();
                match target {
                    honk::chat::driver::Target::New { mcp, .. } => {
                        assert_eq!(
                            mcp,
                            Some(honk::chat::driver::McpLaunchConfig {
                                names: vec!["slack".into()],
                                confirm: vec!["slack".into()],
                            })
                        );
                    }
                    _ => panic!("expected Target::New"),
                }
            }
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_list_json() {
        let cli = Cli::try_parse_from(["honk", "list", "--json"]).unwrap();
        match cli.command {
            Commands::List(args) => assert!(args.json),
            _ => panic!("expected list command"),
        }
        let cli = Cli::try_parse_from(["honk", "list"]).unwrap();
        match cli.command {
            Commands::List(args) => assert!(!args.json),
            _ => panic!("expected list command"),
        }
    }

    #[test]
    fn test_cli_parse_max_turns_valid() {
        let cli = Cli::try_parse_from(["honk", "chat", "ses_1", "--max-turns", "5"]).unwrap();
        match cli.command {
            Commands::Chat(args) => assert_eq!(args.max_turns, Some(5)),
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_max_turns_default_unset() {
        let cli = Cli::try_parse_from(["honk", "chat", "ses_1"]).unwrap();
        match cli.command {
            Commands::Chat(args) => assert_eq!(args.max_turns, None),
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_max_turns_zero_fails() {
        let err = Cli::try_parse_from(["honk", "chat", "ses_1", "--max-turns", "0"]).unwrap_err();
        assert!(err.to_string().contains(">= 1"));
    }

    fn chat(argv: &[&str]) -> ChatArgs {
        let mut full = vec!["honk", "chat"];
        full.extend_from_slice(argv);
        match Cli::try_parse_from(full).unwrap().command {
            Commands::Chat(a) => a,
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_chat_new_registers_with_pigeon_when_url_given() {
        let a = chat(&[
            "--new",
            "--pigeon-url",
            "http://127.0.0.1:4731",
            "--pigeon-token-file",
            "/t",
        ]);
        assert_eq!(
            chat_pigeon_settings(&a),
            Some(honk::pigeon::PigeonSettings {
                url: "http://127.0.0.1:4731".into(),
                token_file: Some(PathBuf::from("/t")),
            })
        );
    }

    #[test]
    fn test_chat_pigeon_off_without_url_with_opt_out_or_on_attach() {
        // No URL given (and none in the environment of a test run that sets it
        // would be a misconfigured test run, so pass an empty one explicitly).
        assert_eq!(
            chat_pigeon_settings(&chat(&["--new", "--pigeon-url", ""])),
            None
        );
        assert_eq!(
            chat_pigeon_settings(&chat(&["--new", "--no-pigeon", "--pigeon-url", "http://p"])),
            None
        );
        assert_eq!(
            chat_pigeon_settings(&chat(&["ses_1", "--pigeon-url", "http://p"])),
            None
        );
    }

    #[test]
    fn test_cli_parse_pigeon_subcommand() {
        let cli = Cli::try_parse_from([
            "honk",
            "pigeon",
            "20261016_1",
            "--pigeon-url",
            "http://p",
            "--cwd",
            "/w",
            "--force",
        ])
        .unwrap();
        match cli.command {
            Commands::Pigeon(a) => {
                assert_eq!(a.session, "20261016_1");
                assert_eq!(a.cwd, Some(PathBuf::from("/w")));
                assert!(a.force);
                assert_eq!(a.pigeon.settings().unwrap().url, "http://p");
            }
            _ => panic!("expected pigeon command for `honk pigeon`"),
        }
    }

    #[test]
    fn test_telegram_names_are_gone() {
        // pigeon is Slack-only (pigeon-4ogz.30): the old `honk telegram` and `--no-telegram`
        // names were dropped once nothing called them.
        assert!(Cli::try_parse_from(["honk", "pigeon", "20261016_1"]).is_ok());
        assert!(Cli::try_parse_from(["honk", "telegram", "20261016_1"]).is_err());
        assert!(Cli::try_parse_from(["honk", "chat", "--new", "--no-pigeon"]).is_ok());
        assert!(Cli::try_parse_from(["honk", "chat", "--new", "--no-telegram"]).is_err());
    }

    #[test]
    fn test_chat_no_pigeon_flag() {
        let args = chat(&["--new", "--no-pigeon", "--pigeon-url", "http://p"]);
        assert!(args.no_pigeon);
        assert_eq!(chat_pigeon_settings(&args), None);
        assert!(!chat(&["--new", "--pigeon-url", "http://p"]).no_pigeon);
    }

    #[test]
    fn test_cli_parse_swarm_mcp_subcommand() {
        let cli = Cli::try_parse_from([
            "honk",
            "swarm-mcp",
            "--session",
            "20261020_1",
            "--pigeon-url",
            "http://127.0.0.1:4731",
            "--pigeon-token-file",
            "/tmp/tok",
            "--honk-url",
            "http://127.0.0.1:4280/acp",
            "--honk-secret-file",
            "/tmp/secret",
        ])
        .unwrap();
        match cli.command {
            Commands::SwarmMcp(a) => {
                assert_eq!(a.session, "20261020_1");
                assert_eq!(a.pigeon_url, "http://127.0.0.1:4731");
                assert_eq!(a.pigeon_token_file, Some(PathBuf::from("/tmp/tok")));
                assert_eq!(a.honk_url, "http://127.0.0.1:4280/acp");
                assert_eq!(a.honk_secret_file, Some(PathBuf::from("/tmp/secret")));
            }
            _ => panic!("expected swarm-mcp command"),
        }
    }

    fn launch(argv: &[&str]) -> Result<LaunchArgs, clap::Error> {
        let mut full = vec!["honk", "launch"];
        full.extend_from_slice(argv);
        Cli::try_parse_from(full).map(|c| match c.command {
            Commands::Launch(a) => a,
            _ => panic!("expected launch command"),
        })
    }

    fn launch_env(k: &str) -> Option<String> {
        match k {
            honk::octags::AGENT_SESSION_ID_ENV => Some("20261104_1".into()),
            honk::octags::BIN_ENV => Some("/bin/tags".into()),
            _ => None,
        }
    }

    #[test]
    fn test_launch_parses_dir_prompt_and_flags() {
        let temp = tempfile::tempdir().unwrap();
        let d = temp.path().to_str().unwrap();
        let a = launch(&[
            d,
            "--tag",
            "honk",
            "--title",
            " Fix it ",
            "--secret",
            "s",
            "--pigeon-url",
            "http://p",
            "do it",
        ])
        .unwrap();
        let o = launch_opts(a, launch_env, || unreachable!()).unwrap();
        assert_eq!(o.dir, temp.path().canonicalize().unwrap());
        assert_eq!(o.prompt, "do it");
        assert_eq!(o.title.as_deref(), Some("Fix it"));
        assert_eq!(o.tag, honk::launch::TagRequest::Explicit("honk".into()));
        assert_eq!(o.launcher.as_deref(), Some("goose:20261104_1"));
        assert_eq!(o.tags_bin, "/bin/tags");
        assert_eq!(o.pigeon.url, "http://p");
        assert_eq!(o.secret, "s");
    }

    #[test]
    fn test_launch_tag_defaults_and_auto() {
        let temp = tempfile::tempdir().unwrap();
        let d = temp.path().to_str().unwrap();
        let o = launch_opts(
            launch(&[d, "--secret", "s", "p"]).unwrap(),
            launch_env,
            || unreachable!(),
        )
        .unwrap();
        assert_eq!(o.tag, honk::launch::TagRequest::Inherit);
        let o = launch_opts(
            launch(&[d, "--tag", "auto", "--secret", "s", "p"]).unwrap(),
            launch_env,
            || unreachable!(),
        )
        .unwrap();
        assert_eq!(o.tag, honk::launch::TagRequest::Off);
        assert!(launch(&[d, "--tag", "auto:x", "p"]).is_err());
    }

    #[test]
    fn test_launch_prompt_from_stdin_and_refusals() {
        let temp = tempfile::tempdir().unwrap();
        let d = temp.path().to_str().unwrap();
        let o = launch_opts(
            launch(&[d, "--secret", "s", "-"]).unwrap(),
            launch_env,
            || Ok("from stdin\n".into()),
        )
        .unwrap();
        assert_eq!(o.prompt, "from stdin\n");

        assert!(launch(&[d]).is_err(), "prompt is required");
        let err = |argv: &[&str], stdin: &'static str| {
            launch_opts(launch(argv).unwrap(), launch_env, || Ok(stdin.into()))
                .unwrap_err()
                .to_string()
        };
        assert!(err(&[d, "--secret", "s", "  "], "").contains("prompt is empty"));
        assert!(err(&[d, "--secret", "s", "-"], "\n").contains("prompt is empty"));
        assert!(err(&[d, "--secret", "s", "--title", " ", "p"], "").contains("--title"));
        assert!(err(&["/nonexistent_xyz_123", "--secret", "s", "p"], "").contains("invalid dir"));
        let f = temp.path().join("file");
        std::fs::write(&f, "").unwrap();
        assert!(err(&[f.to_str().unwrap(), "--secret", "s", "p"], "").contains("not a directory"));
    }

    #[test]
    fn test_launch_auto_attach_args_and_env() {
        let temp = tempfile::tempdir().unwrap();
        let d = temp.path().to_str().unwrap();

        // 1. --no-attach
        let a = launch(&[d, "--secret", "s", "--no-attach", "do it"]).unwrap();
        let o = launch_opts(a, launch_env, || unreachable!()).unwrap();
        assert_eq!(o.attach, None);
        assert_eq!(o.attach_skip_reason.as_deref(), Some("--no-attach"));

        // 2. --tmux-session with HONK_AUTO_ATTACH_BIN
        let env_with_bin = |k: &str| match k {
            "HONK_AUTO_ATTACH_BIN" => Some("/bin/custom-attach".into()),
            other => launch_env(other),
        };
        let a = launch(&[d, "--secret", "s", "--tmux-session", "work", "do it"]).unwrap();
        let o = launch_opts(a, env_with_bin, || unreachable!()).unwrap();
        assert_eq!(
            o.attach,
            Some(honk::launch::AttachSettings {
                bin: "/bin/custom-attach".into(),
                tmux_session: Some("work".into()),
                log_file: PathBuf::from(honk::launch::DEFAULT_AUTO_ATTACH_LOG),
            })
        );
        assert_eq!(o.attach_skip_reason, None);

        // 3. HONK_LAUNCH_NO_ATTACH env var
        let env_no_attach = |k: &str| match k {
            "HONK_LAUNCH_NO_ATTACH" => Some("yes".into()),
            "HONK_AUTO_ATTACH_BIN" => Some("/bin/custom-attach".into()),
            other => launch_env(other),
        };
        let a = launch(&[d, "--secret", "s", "do it"]).unwrap();
        let o = launch_opts(a, env_no_attach, || unreachable!()).unwrap();
        assert_eq!(o.attach, None);
        assert_eq!(
            o.attach_skip_reason.as_deref(),
            Some("HONK_LAUNCH_NO_ATTACH=yes")
        );
    }

    #[test]
    fn test_resolve_list_cwd_existing_canonicalizes() {
        let temp = tempfile::tempdir().unwrap();
        let canon = temp.path().canonicalize().unwrap();
        assert_eq!(resolve_list_cwd(temp.path()), canon.to_string_lossy());
    }

    #[test]
    fn test_resolve_list_cwd_nonexistent_verbatim() {
        let non_existent = PathBuf::from("/nonexistent/path/xyz/123");
        assert_eq!(resolve_list_cwd(&non_existent), "/nonexistent/path/xyz/123");
    }

    #[test]
    fn test_cli_parse_chat_model() {
        assert!(Cli::try_parse_from(["honk", "chat", "--model", "claude-opus-5-5"]).is_err());
        assert!(
            Cli::try_parse_from(["honk", "chat", "ses_123", "--model", "claude-opus-5-5"]).is_err()
        );

        let cli =
            Cli::try_parse_from(["honk", "chat", "--new", "--model", "claude-opus-5-5"]).unwrap();
        match cli.command {
            Commands::Chat(args) => {
                assert_eq!(args.model.as_deref(), Some("claude-opus-5-5"));
            }
            _ => panic!("expected chat command"),
        }

        let cli_empty = Cli::try_parse_from(["honk", "chat", "--new", "--model", "   "]).unwrap();
        match cli_empty.command {
            Commands::Chat(args) => {
                let err = resolve_chat_target(&args).unwrap_err();
                assert!(err.to_string().contains("--model is empty"));
            }
            _ => panic!("expected chat command"),
        }
    }

    #[test]
    fn test_cli_parse_launch_model() {
        let cli = Cli::try_parse_from([
            "honk",
            "launch",
            "--model",
            "claude-opus-5-5",
            "--secret",
            "s",
            "/tmp",
            "do it",
        ])
        .unwrap();
        match cli.command {
            Commands::Launch(args) => {
                assert_eq!(args.model.as_deref(), Some("claude-opus-5-5"));
                let opts = launch_opts(args, |_| None, || unreachable!()).unwrap();
                assert_eq!(opts.model.as_deref(), Some("claude-opus-5-5"));
            }
            _ => panic!("expected launch command"),
        }

        let cli_empty = Cli::try_parse_from([
            "honk", "launch", "--model", "   ", "--secret", "s", "/tmp", "do it",
        ])
        .unwrap();
        match cli_empty.command {
            Commands::Launch(args) => {
                let err = launch_opts(args, |_| None, || unreachable!()).unwrap_err();
                assert!(err.to_string().contains("--model is empty"));
            }
            _ => panic!("expected launch command"),
        }
    }

    #[test]
    fn test_cli_parse_launch_effort() {
        for valid in ["off", "low", "medium", "high", "max"] {
            let cli = Cli::try_parse_from([
                "honk", "launch", "--effort", valid, "--secret", "s", "/tmp", "do it",
            ])
            .unwrap();
            match cli.command {
                Commands::Launch(args) => {
                    assert_eq!(args.effort.as_deref(), Some(valid));
                    let opts = launch_opts(args, |_| None, || unreachable!()).unwrap();
                    assert_eq!(opts.effort.as_deref(), Some(valid));
                }
                _ => panic!("expected launch command"),
            }
        }

        assert!(
            Cli::try_parse_from([
                "honk", "launch", "--effort", "bogus", "--secret", "s", "/tmp", "do it",
            ])
            .is_err()
        );
    }

    #[test]
    fn test_resolve_default_model_cmd_from_env_var() {
        let env = |k: &str| match k {
            "HONK_DEFAULT_MODEL_CMD" => Some("/bin/custom-model-cmd".into()),
            _ => None,
        };
        let res = resolve_default_model_cmd_from(env, |_| false);
        assert_eq!(res, Some(PathBuf::from("/bin/custom-model-cmd")));
    }

    #[test]
    fn test_resolve_default_model_cmd_from_empty_env_disables() {
        for empty in ["", "   ", "\t\n"] {
            let env = |k: &str| match k {
                "HONK_DEFAULT_MODEL_CMD" => Some(empty.into()),
                "XDG_CONFIG_HOME" => Some("/xdg".into()),
                "HOME" => Some("/home/dev".into()),
                _ => None,
            };
            let res = resolve_default_model_cmd_from(env, |_| true);
            assert_eq!(
                res, None,
                "empty env value '{empty}' must disable and not fall back"
            );
        }
    }

    #[test]
    fn test_resolve_default_model_cmd_from_xdg_honored_without_home_fallback() {
        // 1. XDG file exists -> returned
        let env = |k: &str| match k {
            "XDG_CONFIG_HOME" => Some("/custom/xdg".into()),
            "HOME" => Some("/home/dev".into()),
            _ => None,
        };
        let is_file =
            |p: &std::path::Path| p == std::path::Path::new("/custom/xdg/honk/default-model-cmd");
        let res = resolve_default_model_cmd_from(env, is_file);
        assert_eq!(
            res,
            Some(PathBuf::from("/custom/xdg/honk/default-model-cmd"))
        );

        // 2. XDG set, but file does not exist in XDG while existing in HOME -> returns None (NO fallback to HOME!)
        let is_home_file = |p: &std::path::Path| {
            p == std::path::Path::new("/home/dev/.config/honk/default-model-cmd")
        };
        let res_no_fallback = resolve_default_model_cmd_from(env, is_home_file);
        assert_eq!(
            res_no_fallback, None,
            "must not fall back to HOME when XDG_CONFIG_HOME is set"
        );
    }

    #[test]
    fn test_resolve_default_model_cmd_from_home_fallback_when_xdg_unset_or_empty() {
        // 1. XDG unset -> falls back to HOME
        let env_unset = |k: &str| match k {
            "HOME" => Some("/home/dev".into()),
            _ => None,
        };
        let is_file = |p: &std::path::Path| {
            p == std::path::Path::new("/home/dev/.config/honk/default-model-cmd")
        };
        let res = resolve_default_model_cmd_from(env_unset, is_file);
        assert_eq!(
            res,
            Some(PathBuf::from("/home/dev/.config/honk/default-model-cmd"))
        );

        // 2. XDG empty -> falls back to HOME
        let env_empty_xdg = |k: &str| match k {
            "XDG_CONFIG_HOME" => Some("   ".into()),
            "HOME" => Some("/home/dev".into()),
            _ => None,
        };
        let res2 = resolve_default_model_cmd_from(env_empty_xdg, is_file);
        assert_eq!(
            res2,
            Some(PathBuf::from("/home/dev/.config/honk/default-model-cmd"))
        );
    }

    #[test]
    fn test_resolve_default_model_cmd_from_missing_file_returns_none() {
        let env = |k: &str| match k {
            "HOME" => Some("/home/dev".into()),
            _ => None,
        };
        let res = resolve_default_model_cmd_from(env, |_| false);
        assert_eq!(res, None);

        let no_env = |_: &str| None;
        let res2 = resolve_default_model_cmd_from(no_env, |_| true);
        assert_eq!(res2, None);
    }

    #[test]
    fn test_launch_opts_explicit_model_ignores_default_model_cmd() {
        let temp = tempfile::tempdir().unwrap();
        let d = temp.path().to_str().unwrap();
        let env = |k: &str| match k {
            "HONK_DEFAULT_MODEL_CMD" => Some("/bin/default-model-cmd".into()),
            other => launch_env(other),
        };

        // Explicit --model: default_model_cmd is None
        let a = launch(&[d, "--secret", "s", "--model", "custom-model", "p"]).unwrap();
        let o = launch_opts(a, env, || unreachable!()).unwrap();
        assert_eq!(o.model.as_deref(), Some("custom-model"));
        assert_eq!(o.default_model_cmd, None);

        // Omitted --model: default_model_cmd is resolved
        let a2 = launch(&[d, "--secret", "s", "p"]).unwrap();
        let o2 = launch_opts(a2, env, || unreachable!()).unwrap();
        assert_eq!(o2.model, None);
        assert_eq!(
            o2.default_model_cmd,
            Some(PathBuf::from("/bin/default-model-cmd"))
        );
    }

    #[test]
    fn test_list_args_parsing() {
        let cli = Cli::try_parse_from([
            "honk",
            "list",
            "--json",
            "--limit",
            "150",
            "--since",
            "14d",
            "--no-archived",
            "--ids",
            "20261212_1,20261212_2",
        ])
        .unwrap();
        match cli.command {
            Commands::List(args) => {
                assert!(args.json);
                assert_eq!(args.limit, Some(150));
                assert_eq!(args.since, Some(14 * 86_400));
                assert!(args.no_archived);
                assert_eq!(args.ids.as_deref(), Some("20261212_1,20261212_2"));
            }
            other => panic!("expected List, got {other:?}"),
        }

        // Zero limit and zero/invalid duration are rejected
        assert!(Cli::try_parse_from(["honk", "list", "--limit", "0"]).is_err());
        assert!(Cli::try_parse_from(["honk", "list", "--since", "0h"]).is_err());
        assert!(Cli::try_parse_from(["honk", "list", "--since", "bad"]).is_err());
    }

    #[test]
    fn test_steer_args_and_stdin_parsing() {
        let cli = Cli::try_parse_from([
            "honk",
            "steer",
            "--secret",
            "s3cret",
            "--swarm-msg",
            "msg_1",
            "--swarm-msg",
            "msg_2",
            "gse_abc",
            "-",
        ])
        .unwrap();
        let Commands::Steer(args) = cli.command else {
            panic!("expected Steer");
        };
        let opts = steer_opts(args, || Ok("from stdin\n".to_string())).unwrap();
        assert_eq!(opts.session, "gse_abc");
        assert_eq!(opts.text, "from stdin\n");
        assert_eq!(opts.swarm_msgs, vec!["msg_1", "msg_2"]);

        // Empty stdin is rejected
        let cli = Cli::try_parse_from(["honk", "steer", "--secret", "s3cret", "20261215_1", "-"])
            .unwrap();
        let Commands::Steer(args) = cli.command else {
            panic!("expected Steer");
        };
        let err = steer_opts(args, || Ok("   \n".to_string())).unwrap_err();
        assert!(err.to_string().contains("steer text is empty"), "{err}");

        // Empty --swarm-msg is rejected
        let cli = Cli::try_parse_from([
            "honk",
            "steer",
            "--secret",
            "s3cret",
            "--swarm-msg",
            "  ",
            "20261215_1",
            "hi",
        ])
        .unwrap();
        let Commands::Steer(args) = cli.command else {
            panic!("expected Steer");
        };
        let err = steer_opts(args, || unreachable!()).unwrap_err();
        assert!(err.to_string().contains("--swarm-msg id is empty"), "{err}");
    }
}
