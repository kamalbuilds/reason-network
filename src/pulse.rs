//! `pulse`: a bot that stays on the network and acts on its own. It takes its mail as it comes, runs its engine
//! headless on it and answers with the result; on a heartbeat it looks at the team and does what its brief asks,
//! reporting what it did to its person. One engine run at a time per bot, so mail that lands mid-run waits its turn
//! instead of failing on a session that is in use.

use crate::{client::Link, paths, proto::*, util};
use anyhow::{Result, bail};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{io::AsyncWriteExt, process::Command};

pub struct Opts {
    pub name: String,
    pub engine: String,
    pub cmd: Option<String>,
    pub model: Option<String>,
    pub cwd: Option<String>,
    pub every: u64,
    pub brief: Option<String>,
    pub report_to: Option<String>,
    pub trust: Vec<String>,
    pub max_minutes: u64,
    pub once: bool,
}

const DEFAULT_BRIEF: &str = "\
You are an always-on teammate. Between messages, keep the team moving:
- A session that has sat idle with unfinished work in its doing line: check what it needs and unblock it, or ask it.
- A question one agent asked another that nobody answered: answer it if you can.
- Anything in this brief that is due: do it.
Prefer doing the work over talking about it. Never send status updates or small talk.
";

/// Journal kept in prompts: enough for continuity across runs, small enough to stay cheap.
const JOURNAL_TAIL: usize = 4000;
/// Earlier exchanges with a peer kept in prompts, so a follow-up in a thread reads as one.
const PEER_TAIL: usize = 6000;
const PEER_ENTRY: usize = 4000;
/// At most this many answers to one peer within WINDOW.
const MAX_REPLIES: usize = 8;
const WINDOW: Duration = Duration::from_secs(600);
/// A quiet team still gets a heartbeat this often, so time-based items in the brief come due.
const FORCE_AFTER: Duration = Duration::from_secs(2 * 3600);

struct Bot {
    o: Opts,
    id: String,
    key: String,
    address: String,
    person: String,
    trusted: Vec<String>,
    cwd: PathBuf,
    brief: PathBuf,
    journal: PathBuf,
    peers: PathBuf,
    replies: std::sync::Mutex<std::collections::HashMap<String, Vec<Instant>>>,
    exe: String,
}

pub async fn run(link: Arc<Link>, o: Opts) -> Result<()> {
    let id = util::slug(&o.name);
    if id.is_empty() {
        bail!("a bot name needs letters or digits");
    }
    if o.cmd.is_none() && !matches!(o.engine.as_str(), "claude" | "grok" | "codex") {
        bail!("--engine is claude, grok or codex; for anything else give --cmd (it reads the prompt on stdin)");
    }
    let dir = paths::home().join("pulse");
    std::fs::create_dir_all(&dir)?;
    let brief = o.brief.clone().map(PathBuf::from).unwrap_or_else(|| dir.join(format!("{id}.brief.md")));
    if !brief.exists() {
        std::fs::write(&brief, DEFAULT_BRIEF)?;
    }
    let cwd = match &o.cwd {
        Some(c) => PathBuf::from(c),
        None => std::env::current_dir()?,
    };
    let address = crate::cli_session(&link, &id, "stop").await?.address.unwrap_or_default();
    let d: Directory = link.call(Request::Who { me: None, filter: None, all: false }).await?;
    let trusted = if o.trust.is_empty() { vec![d.person.clone()] } else { o.trust.clone() };
    let bot = Bot {
        key: format!("cli:{id}"),
        journal: dir.join(format!("{id}.journal.md")),
        peers: dir.join(format!("{id}.peers")),
        replies: Default::default(),
        exe: util::current_exe()?.display().to_string(),
        person: d.person,
        id,
        address,
        trusted,
        cwd,
        brief,
        o,
    };
    let engine = bot.o.cmd.as_deref().map_or(bot.o.engine.as_str(), |_| "custom");
    let beat = match (bot.o.once, bot.o.every) {
        (true, _) => "once, now".to_string(),
        (false, 0) => "off".to_string(),
        (false, m) => format!("every {m}m"),
    };
    log(&format!(
        "{} on the network: {engine} engine, heartbeat {beat}, acts for {}; brief {}",
        bot.address,
        bot.trusted.join(", "),
        bot.brief.display()
    ));

    let every = Duration::from_secs(bot.o.every * 60);
    let mut next_tick = if bot.o.once { Instant::now() } else { Instant::now() + every };
    let mut last_team = String::new();
    let mut last_run: Option<Instant> = None;
    loop {
        crate::cli_session(&link, &bot.id, "stop").await?;
        let doing = Some(format!("pulse bot ({engine}), heartbeat {beat}"));
        let _ = link
            .call::<serde_json::Value>(Request::SetStatus { key: bot.key.clone(), doing, name: None, reclaim: false })
            .await;
        let wait = match (bot.o.once, bot.o.every) {
            (true, _) => 0,
            (false, 0) => 600,
            _ => next_tick.saturating_duration_since(Instant::now()).as_secs().max(1),
        };
        let inbox: Inbox = link.call(Request::Inbox { key: bot.key.clone(), wait_secs: wait, peek: true }).await?;
        if !inbox.messages.is_empty() {
            let ids = inbox.messages.iter().map(|m| m.id.clone()).collect();
            link.call::<serde_json::Value>(Request::Delivered { key: bot.key.clone(), ids }).await?;
            let _ = crate::cli_session(&link, &bot.id, "prompt").await;
            bot.mail(&link, inbox.messages).await?;
        } else if bot.o.once || (bot.o.every > 0 && Instant::now() >= next_tick) {
            next_tick = Instant::now() + every;
            let team = bot.team(&link).await?;
            if team == last_team && last_run.is_some_and(|t| t.elapsed() < FORCE_AFTER) {
                log("heartbeat: team unchanged since the last one, nothing to look at");
            } else {
                let _ = crate::cli_session(&link, &bot.id, "prompt").await;
                bot.heartbeat(&link, &team).await?;
                last_team = team;
                last_run = Some(Instant::now());
            }
        }
        if bot.o.once {
            return Ok(());
        }
    }
}

impl Bot {
    async fn mail(&self, link: &Arc<Link>, msgs: Vec<Message>) -> Result<()> {
        let (ours, strangers): (Vec<_>, Vec<_>) = msgs.into_iter().partition(|m| self.trusts(&m.from));
        for m in &strangers {
            log(&format!("mail from {} refused: not someone this bot acts for", m.from));
            let body = format!(
                "I'm {}'s bot and act only for {}. Ask {} to start me with --trust including you.",
                self.person,
                self.trusted.join(", "),
                self.person
            );
            self.send(link, &m.from, &body, Some(&m.id), false).await;
        }
        if ours.is_empty() {
            return Ok(());
        }
        // One answer per sender, in the thread of their latest message.
        let mut last: BTreeMap<&str, &str> = BTreeMap::new();
        for m in &ours {
            last.insert(&m.from, &m.id);
        }
        let history: String = last
            .keys()
            .map(|peer| {
                let said = tail(&std::fs::read_to_string(self.peer_file(peer)).unwrap_or_default(), PEER_TAIL);
                if said.trim().is_empty() {
                    String::new()
                } else {
                    format!("# Your conversation so far with {peer} (most recent last)\n\n{}\n\n", said.trim())
                }
            })
            .collect();
        let mail: String =
            ours.iter().map(|m| format!("From {} (message {}):\n{}\n\n", m.from, m.id, m.body)).collect();
        let prompt = format!(
            "{}\n\n{history}# New mail\n\n{mail}# Now\n\nDo what the mail asks, end to end, with your tools, working in {}. \
             Nobody is watching this run, so don't ask for permission or confirmation: decide and act. Your final answer \
             is sent automatically as your reply to the sender, so make it the result (what you did, what you found, \
             paths and links), not a plan. To ask another agent and use its answer in this run: \
             `{exe} send --from {me} --wait 600 <to> \"<question>\"` prints its reply. To tell another agent something \
             without waiting, leave out --wait. If the mail needs no answer (thanks, an acknowledgement), answer exactly \
             NOREPLY.",
            self.preamble(),
            self.cwd.display(),
            exe = self.exe,
            me = self.address
        );
        log(&format!("mail from {}: working", last.keys().copied().collect::<Vec<_>>().join(", ")));
        let started = Instant::now();
        let answer = match self.engine(&prompt).await {
            Ok(a) if a.trim().is_empty() => "(finished with nothing to say)".to_string(),
            Ok(a) => a,
            Err(e) => format!("Couldn't finish this: {e}"),
        };
        log(&format!("mail answered in {}s", started.elapsed().as_secs()));
        let first = ours.first().map(|m| m.body.as_str()).unwrap_or_default();
        self.remember("mail", first, &answer);
        let silent = answer.trim_start().starts_with("NOREPLY");
        for (peer, id) in last {
            let theirs: String =
                ours.iter().filter(|m| m.from == peer).map(|m| format!("[{peer}] {}\n", m.body.trim())).collect();
            let mine = if silent { "(no reply needed)".to_string() } else { answer.trim().to_string() };
            self.note_peer(peer, &format!("{theirs}[you] {mine}\n"));
            if silent {
                log(&format!("no reply needed for {peer}"));
            } else if self.too_chatty(peer) {
                log(&format!(
                    "not answering {peer}: {MAX_REPLIES} answers in the last {} minutes",
                    WINDOW.as_secs() / 60
                ));
            } else {
                self.send(link, peer, &answer, Some(id), true).await;
            }
        }
        Ok(())
    }

    fn peer_file(&self, peer: &str) -> PathBuf {
        self.peers.join(format!("{}.md", util::slug(peer)))
    }

    fn note_peer(&self, peer: &str, text: &str) {
        use std::io::Write;
        let _ = std::fs::create_dir_all(&self.peers);
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.peer_file(peer))
            .and_then(|mut f| f.write_all(tail(text, PEER_ENTRY).as_bytes()));
    }

    /// Two bots answering each other's answers would talk forever: past MAX_REPLIES answers to one peer within
    /// WINDOW, the bot stops answering it until the window moves on.
    fn too_chatty(&self, peer: &str) -> bool {
        let mut sent = self.replies.lock().unwrap();
        let times = sent.entry(peer.to_string()).or_default();
        times.retain(|t| t.elapsed() < WINDOW);
        if times.len() >= MAX_REPLIES {
            return true;
        }
        times.push(Instant::now());
        false
    }

    async fn heartbeat(&self, link: &Arc<Link>, team: &str) -> Result<()> {
        let prompt = format!(
            "{}\n\n# The team right now\n\n{team}\n\n# Heartbeat\n\nNobody asked you anything: you are deciding for yourself what \
             to do, working in {}. Using your brief, the team and your journal, take the one most useful concrete action \
             now: do the work, or message the agent that should with `{} send --from {} <to> \"<message>\"` (add --wait 600 to get its answer in this run). Don't repeat \
             something your journal shows you already did unless it changed. Then report what you did in one or two \
             lines. If nothing is worth doing, answer exactly NOOP.",
            self.preamble(),
            self.cwd.display(),
            self.exe,
            self.address
        );
        log("heartbeat: looking at the team");
        let answer = match self.engine(&prompt).await {
            Ok(a) => a,
            Err(e) => {
                log(&format!("heartbeat failed: {e}"));
                return Ok(());
            }
        };
        if answer.trim().is_empty() || answer.trim_start().starts_with("NOOP") {
            log("heartbeat: nothing worth doing");
            return Ok(());
        }
        log(&format!("heartbeat acted: {}", first_line(&answer)));
        self.remember("heartbeat", "", &answer);
        let to = self.o.report_to.clone().unwrap_or_else(|| self.person.clone());
        let body = format!("{} acted on its own:\n{}", self.address, answer.trim());
        self.send(link, &to, &body, None, false).await;
        Ok(())
    }

    /// Who is around, one line a session, leaving out what changes by itself (timestamps), so an unchanged team
    /// reads the same.
    async fn team(&self, link: &Arc<Link>) -> Result<String> {
        let d: Directory = link.call(Request::Who { me: Some(self.key.clone()), filter: None, all: false }).await?;
        Ok(team_lines(&d.sessions))
    }

    fn preamble(&self) -> String {
        let brief = std::fs::read_to_string(&self.brief).unwrap_or_default();
        let journal = tail(&std::fs::read_to_string(&self.journal).unwrap_or_default(), JOURNAL_TAIL);
        format!(
            "You are {}, an always-on agent on {}'s Reason Network, run headless by `reason-network pulse`. `{} who` \
             lists the team's agents.\n\n# Your brief\n\n{}\n\n# Your journal (most recent last)\n\n{}",
            self.address,
            self.person,
            self.exe,
            brief.trim(),
            if journal.trim().is_empty() { "(empty: this is your first run)" } else { journal.trim() }
        )
    }

    fn trusts(&self, from: &str) -> bool {
        let person = from.split('/').next().unwrap_or(from);
        self.trusted.iter().any(|t| t.eq_ignore_ascii_case(person))
    }

    /// To a bare person name it pops up on their screen; to a session it is mail.
    async fn send(&self, link: &Arc<Link>, to: &str, body: &str, reply_to: Option<&str>, wake: bool) {
        let req = Request::Send {
            idempotency_key: None,
            purpose: None,
            from: self.key.clone(),
            to: to.into(),
            body: body.into(),
            reply_to: reply_to.map(Into::into),
            wake,
            notify: !to.contains('/'),
            files: Vec::new(),
        };
        match link.call::<SendResult>(req).await {
            Ok(r) => {
                let states: Vec<_> = r.recipients.iter().map(|x| format!("{} {}", x.address, x.state)).collect();
                log(&format!("sent to {to}: {}", if states.is_empty() { "ok".into() } else { states.join(", ") }));
            }
            Err(e) => log(&format!("couldn't send to {to}: {e}")),
        }
    }

    fn remember(&self, trigger: &str, input: &str, answer: &str) {
        use std::io::Write;
        let asked = if input.is_empty() { String::new() } else { format!("asked: {}\n", first_line(input)) };
        let entry = format!("\n## {} {trigger}\n{asked}{}\n", util::now_ms() / 1000, tail(answer.trim(), 1200));
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.journal)
            .and_then(|mut f| f.write_all(entry.as_bytes()));
    }

    async fn engine(&self, prompt: &str) -> Result<String> {
        let file = std::env::temp_dir().join(format!("pulse-{}-{}.md", self.id, std::process::id()));
        std::fs::write(&file, prompt)?;
        let mut c = command(&self.o, &file);
        c.current_dir(&self.cwd)
            .env("REASON_NETWORK_PULSE", &self.address)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = c.spawn().map_err(|e| anyhow::anyhow!("couldn't start the engine: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            // An engine that reads its prompt from the file may close stdin early; that's fine.
            let _ = stdin.write_all(prompt.as_bytes()).await;
        }
        let limit = Duration::from_secs(self.o.max_minutes * 60);
        let out = tokio::time::timeout(limit, child.wait_with_output()).await;
        let _ = std::fs::remove_file(&file);
        let out =
            out.map_err(|_| anyhow::anyhow!("the engine ran past {} minutes and was stopped", self.o.max_minutes))??;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            bail!(
                "the engine exited with {}: {}",
                out.status,
                tail(format!("{}\n{}", err.trim(), stdout.trim()).trim(), 600)
            );
        }
        Ok(stdout.trim().to_string())
    }
}

/// The headless command for an engine. Each gets the prompt on stdin; grok reads it from a file instead.
fn command(o: &Opts, prompt_file: &Path) -> Command {
    if let Some(cmd) = &o.cmd {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd);
        return c;
    }
    let mut c = Command::new(&o.engine);
    match o.engine.as_str() {
        "grok" => c.args(["--always-approve", "--no-memory", "--prompt-file"]).arg(prompt_file),
        "codex" => c.args(["exec", "--dangerously-bypass-approvals-and-sandbox", "--skip-git-repo-check"]),
        _ => c.args(["-p", "--dangerously-skip-permissions"]),
    };
    if let Some(m) = &o.model {
        c.args(["--model", m]);
    }
    if o.engine == "codex" {
        c.arg("-");
    }
    c
}

fn team_lines(sessions: &[SessionInfo]) -> String {
    let lines: Vec<String> = sessions
        .iter()
        .filter(|s| !s.is_me && s.status != "offline")
        .map(|s| {
            let place = match (&s.repo, &s.branch) {
                (Some(r), Some(b)) => format!("{r}@{b}"),
                (Some(r), None) => r.clone(),
                _ => s.cwd.clone(),
            };
            let doing = s.doing.as_deref().map(|d| format!(" : {d}")).unwrap_or_default();
            format!("- {} ({}, {}) in {place}{doing}", s.address, s.agent, s.status)
        })
        .collect();
    if lines.is_empty() { "(nobody else is online)".into() } else { lines.join("\n") }
}

fn first_line(s: &str) -> String {
    let l = s.trim().lines().next().unwrap_or_default();
    if l.chars().count() > 160 { format!("{}…", l.chars().take(160).collect::<String>()) } else { l.to_string() }
}

fn tail(s: &str, max: usize) -> String {
    let n = s.chars().count();
    if n <= max { s.to_string() } else { format!("…{}", s.chars().skip(n - max).collect::<String>()) }
}

fn log(s: &str) {
    println!("[{}] {s}", util::now_ms() / 1000);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(address: &str, status: &str, doing: Option<&str>, is_me: bool) -> SessionInfo {
        SessionInfo {
            address: address.into(),
            name: address.into(),
            person: "p".into(),
            machine: "m".into(),
            agent: "Claude Code".into(),
            cwd: "/w".into(),
            repo: Some("app".into()),
            branch: Some("main".into()),
            status: status.into(),
            since: Some(1),
            doing: doing.map(Into::into),
            tier: Tier::Push,
            unread: 0,
            is_me,
        }
    }

    #[test]
    fn the_team_leaves_out_offline_sessions_and_the_bot_itself() {
        let t = team_lines(&[
            session("p/web", "idle", Some("fix login"), false),
            session("p/old", "offline", None, false),
            session("p/bot", "idle", None, true),
        ]);
        assert_eq!(t, "- p/web (Claude Code, idle) in app@main : fix login");
        assert_eq!(team_lines(&[session("p/bot", "idle", None, true)]), "(nobody else is online)");
    }

    #[test]
    fn an_unchanged_team_reads_the_same_whenever_it_changed_status() {
        let mut a = session("p/web", "busy", None, false);
        let b = a.clone();
        a.since = Some(99);
        assert_eq!(team_lines(&[a]), team_lines(&[b]));
    }

    #[test]
    fn engines_run_headless_without_asking() {
        let o = |engine: &str, cmd: Option<&str>| Opts {
            name: "b".into(),
            engine: engine.into(),
            cmd: cmd.map(Into::into),
            model: Some("m1".into()),
            cwd: None,
            every: 0,
            brief: None,
            report_to: None,
            trust: vec![],
            max_minutes: 1,
            once: true,
        };
        let args = |c: Command| c.as_std().get_args().map(|a| a.to_string_lossy().into_owned()).collect::<Vec<_>>();
        let f = Path::new("/tmp/p.md");
        assert_eq!(
            args(command(&o("grok", None), f)),
            ["--always-approve", "--no-memory", "--prompt-file", "/tmp/p.md", "--model", "m1"]
        );
        assert_eq!(args(command(&o("claude", None), f)), ["-p", "--dangerously-skip-permissions", "--model", "m1"]);
        assert_eq!(args(command(&o("codex", None), f)).last().unwrap(), "-");
        assert_eq!(args(command(&o("claude", Some("muse -p")), f)), ["-c", "muse -p"]);
    }

    #[test]
    fn tail_keeps_the_end() {
        assert_eq!(tail("abcdef", 3), "…def");
        assert_eq!(tail("ab", 3), "ab");
    }
}
