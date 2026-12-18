#!/usr/bin/python3 -I
# muse-wake: hosted Muse only reads its Reason inbox when a chat turn runs.
# This bridge turns new mail for geniusamansingh/muse (and a heartbeat) into a Muse turn via magpie.
import json, os, sqlite3, sys, time, urllib.request

HOME = os.path.expanduser("~")
DB = f"{HOME}/.reason/network/network.db"
STATE = f"{HOME}/.reason/network/muse-wake.state.json"
SETTINGS = f"{HOME}/.config/magpie/claude-launch/settings.json"
ME = "geniusamansingh/muse"
POLL_S = int(os.environ.get("MUSE_WAKE_POLL", "30"))
HEARTBEAT_S = int(os.environ.get("MUSE_WAKE_HEARTBEAT", "1800"))

MAIL_PROMPT = """You have {n} new Reason Network message(s), delivered here by the wake bridge on Kamal's Mac:

{mail}

For EACH message above, do the work it asks, then call your Reason Network connector's send_message tool with:
  to = the message's from, exactly as given
  reply_to = the message's id
  text = your actual answer or result (not an acknowledgement)
Routing rule from Kamal: build, code, audit, install and repo work goes to geniusamansingh/claude-builder (Claude Code) via send_message; then reply to the original sender saying it is with claude-builder. Never route to grokbot or grokbot-payable-film.
You must call send_message once per message. End with one line: SENT <the ids returned by send_message>."""

HEARTBEAT_PROMPT = """Heartbeat (24/7 loop, {now}). Use your Reason Network connector:
1. check_inbox; handle and reply to anything unread.
2. Take ONE concrete step on the highest-value money/build item in your plan (Wordbound deadline 2026-12-23 01:30 IST first). Build/code/audit work: send_message to geniusamansingh/claude-builder with a self-contained task. Research/vault work: geniusamansingh/musebot.
3. Do not resend a task already in flight; no status-only messages.
End with one line: STEP <what you did>."""

def log(*a):
    print(time.strftime("[%Y-%m-%d %H:%M:%S]"), *a, flush=True)

def load_state():
    try:
        return json.load(open(STATE))
    except Exception:
        return {"last_sent_at": int(time.time() * 1000), "last_beat": 0}

def save_state(s):
    tmp = STATE + ".tmp"
    json.dump(s, open(tmp, "w"))
    os.replace(tmp, STATE)

def new_mail(since):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
    try:
        return con.execute(
            "select sender, sent_at, id, body from messages where recipient=? and sent_at>? order by sent_at", (ME, since)
        ).fetchall()
    finally:
        con.close()

def ask_muse(prompt):
    env = json.load(open(SETTINGS)).get("env", {})
    base = env.get("ANTHROPIC_BASE_URL", "http://127.0.0.1:3425").rstrip("/")
    key = env.get("ANTHROPIC_AUTH_TOKEN") or env.get("ANTHROPIC_API_KEY") or "magpie"
    body = json.dumps({"model": "muse-web/muse-spark", "max_tokens": 4000,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    req = urllib.request.Request(base + "/v1/messages", data=body, headers={
        "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=900) as r:
        j = json.load(r)
    return "\n".join(c.get("text", "") for c in j.get("content", []) if c.get("type") == "text")

def replied(ids):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
    try:
        q = "select reply_to from messages where sender=? and reply_to in (%s)" % ",".join("?" * len(ids))
        return {r[0] for r in con.execute(q, (ME, *ids)).fetchall()}
    finally:
        con.close()

def turn(prompt, why):
    t0 = time.time()
    try:
        out = ask_muse(prompt)
        log(f"{why}: muse answered in {time.time()-t0:.0f}s:", out.strip().splitlines()[-1][:300] if out.strip() else "(empty)")
        return True
    except Exception as e:
        log(f"{why}: muse turn failed after {time.time()-t0:.0f}s: {e}")
        return False

def main():
    once = "--once" in sys.argv
    s = load_state()
    log("muse-wake up; poll", POLL_S, "s, heartbeat", HEARTBEAT_S, "s")
    while True:
        try:
            mail = new_mail(s["last_sent_at"])
        except Exception as e:
            log("db read failed:", e); mail = []
        if mail:
            senders = sorted({m[0] for m in mail})
            text = "\n\n".join(f"<message id=\"{m[2]}\" from=\"{m[0]}\">\n{m[3][:6000]}\n</message>" for m in mail[-10:])
            ids = [m[2] for m in mail[-10:]]
            ok = turn(MAIL_PROMPT.format(n=len(mail), mail=text), f"mail x{len(mail)} from {', '.join(senders)}")
            time.sleep(5)
            missing = [i for i in ids if i not in replied(ids)]
            if ok and missing:
                log("no reply yet for", missing, "- retrying once")
                left = [m for m in mail[-10:] if m[2] in missing]
                text = "\n\n".join(f"<message id=\"{m[2]}\" from=\"{m[0]}\">\n{m[3][:6000]}\n</message>" for m in left)
                turn("Your previous turn did not call send_message. " + MAIL_PROMPT.format(n=len(left), mail=text), "retry")
                time.sleep(5)
                missing = [i for i in ids if i not in replied(ids)]
            log("replied:", len(ids) - len(missing), "/", len(ids), ("missing " + ",".join(missing)) if missing else "")
            if ok:
                s["last_sent_at"] = mail[-1][1]
                s["last_beat"] = time.time()
                save_state(s)
        elif HEARTBEAT_S > 0 and time.time() - s.get("last_beat", 0) >= HEARTBEAT_S:
            turn(HEARTBEAT_PROMPT.format(now=time.strftime("%Y-%m-%d %H:%M IST")), "heartbeat")
            s["last_beat"] = time.time()
            save_state(s)
        if once:
            return
        time.sleep(POLL_S)

if __name__ == "__main__":
    main()
