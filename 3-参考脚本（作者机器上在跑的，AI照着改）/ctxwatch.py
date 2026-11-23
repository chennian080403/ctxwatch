#!/usr/bin/env python3
"""ctxwatch — context-window + token monitor for pi / Claude Code bots (stdlib only).

Reads pi `--mode json` event streams, pi session files and Claude Code transcripts,
normalizes one record per model call, tracks each session's context usage against the
model's context window, and raises alerts (context_warn / context_critical / spike /
duplicate / retry). Report only: it never compacts, kills or switches anything.

Usage:
  ctxwatch start  --name T --source <file|dir|glob|profile|agent|claude|claude-a|-> [--warn 25]
  ctxwatch watch  --name T --source ... [--interval 30]        # foreground loop (start runs this)
  ctxwatch scan   --name T --source ...                         # one-shot incremental ingest
  ctxwatch check  [--name T] --source ... [--context-window N] # exit 0 ok / 2 warn / 1 error
  ctxwatch status [--name T] [--exit-code]
  ctxwatch tokens [--name T] [--source ...]
  ctxwatch alerts [--name T] [--since 1h|30m|2026-10-20T10:00] [--type spike]
  ctxwatch stop   --name T | --all
  ctxwatch list

Global flags (before or after the subcommand): --base-dir DIR (env CTXWATCH_HOME), --json, -q.
Base dir default: ~/.ctxwatch (override with --base-dir or CTXWATCH_HOME).
Env: CTXWATCH_CONTEXT_WINDOW, CTXWATCH_WARN, CTXWATCH_CRITICAL, CTXWATCH_SPIKE_MULT, ...
(see `ctxwatch <sub> --help`), CTXWATCH_PI_HOME (default ~/.pi), CTXWATCH_NO_NOTIFY=1.
"""
import argparse
import csv
import fcntl
import glob
import hashlib
import io
import json
import os
import re
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

SEEN_MAX = 200000
SESSIONS_MAX = 300
RECENT_ALERTS = 50
CSV_FIELDS = ["ts", "task", "session_id", "round", "step", "model", "provider", "kind",
              "input", "output", "cacheRead", "cacheWrite", "reasoning", "total",
              "cost_reported", "cost_est", "stopReason", "error", "prompt_hash", "call_key",
              "source_file"]
ALERT_TYPES = ["context_warn", "context_critical", "spike", "duplicate", "retry"]

# dest, env, type, default, help
OPTION_DEFS = [
    ("context_window", "CTXWATCH_CONTEXT_WINDOW", int, None, "context window (tokens) for every session; overrides models.json"),
    ("claude_context_window", "CTXWATCH_CLAUDE_CONTEXT_WINDOW", int, 200000, "context window for Claude models ('[1m]' models use 1000000)"),
    ("warn", "CTXWATCH_WARN", float, 25.0, "alert when remaining%% <= this"),
    ("critical", "CTXWATCH_CRITICAL", float, 10.0, "second alert level, remaining%% <= this"),
    ("hysteresis", "CTXWATCH_HYSTERESIS", float, 5.0, "re-arm an alert once remaining%% > level + this"),
    ("interval", "CTXWATCH_INTERVAL", float, 30.0, "poll interval seconds (watch/start)"),
    ("spike_mult", "CTXWATCH_SPIKE_MULT", float, 3.0, "spike if call total > mult x rolling median"),
    ("spike_window", "CTXWATCH_SPIKE_WINDOW", int, 20, "rolling median window (calls)"),
    ("spike_abs", "CTXWATCH_SPIKE_ABS", int, 200000, "spike if call total > this"),
    ("dup_window", "CTXWATCH_DUP_WINDOW", float, 300.0, "duplicate prompt window seconds"),
    ("max_retries", "CTXWATCH_MAX_RETRIES", int, 3, "retry alert when retries for one prompt exceed this"),
    ("price_in", "CTXWATCH_PRICE_IN", float, 0.0, "USD per 1M input tokens (cost estimate)"),
    ("price_out", "CTXWATCH_PRICE_OUT", float, 0.0, "USD per 1M output tokens"),
    ("price_cache_read", "CTXWATCH_PRICE_CACHE_READ", float, 0.0, "USD per 1M cache-read tokens"),
    ("price_cache_write", "CTXWATCH_PRICE_CACHE_WRITE", float, 0.0, "USD per 1M cache-write tokens"),
    ("no_notify", "CTXWATCH_NO_NOTIFY", bool, False, "disable macOS notifications"),
]


# ---------------------------------------------------------------- small helpers
def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def local(t):
    return datetime.fromtimestamp(t).strftime("%Y-%m-%d %H:%M:%S") if t else "-"


def parse_ts(v):
    """Epoch seconds from ms/s number or ISO string; None if unknown."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return v / 1000.0 if v > 1e11 else float(v)
    if isinstance(v, str) and v:
        s = v.strip().replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(s).timestamp()
        except ValueError:
            m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", s)
            if m:
                try:
                    return datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc).timestamp()
                except ValueError:
                    return None
    return None


def parse_since(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smhd])", s.strip())
    if m:
        return time.time() - float(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]
    t = parse_ts(s)
    if t is None:
        raise ValueError("bad --since value: %r" % s)
    return t


def num(d, k):
    v = d.get(k) if isinstance(d, dict) else None
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return 0
    return int(v)


def sha(s, n=12, algo="sha256"):
    return hashlib.new(algo, s.encode("utf-8", "replace")).hexdigest()[:n]


def text_of(content):
    if isinstance(content, str):
        return content
    out = []
    if isinstance(content, list):
        for b in content:
            if isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str):
                out.append(b["text"])
    return "\n".join(out)


def atomic_write(path, text):
    tmp = "%s.tmp.%d" % (path, os.getpid())
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def append(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, text.encode("utf-8"))
    finally:
        os.close(fd)


def jdump(o):
    return json.dumps(o, ensure_ascii=False, sort_keys=False)


def read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def pi_home():
    return os.path.expanduser(os.environ.get("CTXWATCH_PI_HOME") or "~/.pi")


def default_base():
    if os.environ.get("CTXWATCH_HOME"):
        return os.path.expanduser(os.environ["CTXWATCH_HOME"])
    return os.path.expanduser("~/.ctxwatch")


def safe_name(name):
    name = (name or "default").strip().replace("/", "_").replace("\\", "_")
    return name if name not in ("", ".", "..") else "default"


def pid_alive(pid):
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def read_pid(tdir):
    try:
        with open(os.path.join(tdir, "watch.pid")) as f:
            return int(f.read().strip() or 0)
    except (OSError, ValueError):
        return 0


class TaskLock(object):
    def __init__(self, tdir):
        self.path = os.path.join(tdir, ".lock")

    def __enter__(self):
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        fcntl.flock(self.fd, fcntl.LOCK_EX)
        return self

    def __exit__(self, *a):
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)


# ---------------------------------------------------------------- sources
def walk_jsonl(d):
    out = []
    for root, dirs, files in os.walk(d):
        dirs[:] = sorted(x for x in dirs if not x.startswith("."))
        out.extend(os.path.join(root, f) for f in sorted(files) if f.endswith(".jsonl") and not f.startswith("."))
    return out


def expand_source(s):
    """Return list of jsonl files for one --source spec (stdin '-' handled by caller)."""
    p = os.path.expanduser(s)
    if ("/" in s or s.startswith(".")) and os.path.exists(p):
        pass
    elif s == "claude" or re.fullmatch(r"claude-[\w.-]+", s):
        return walk_jsonl(os.path.expanduser("~/.%s/projects" % s))
    elif s == "agent":
        return walk_jsonl(os.path.join(pi_home(), "agent", "sessions"))
    elif "/" not in s and os.path.isdir(os.path.join(pi_home(), "profiles", s)):
        return walk_jsonl(os.path.join(pi_home(), "profiles", s, "sessions"))
    if os.path.isfile(p):
        return [p]
    if os.path.isdir(p):
        sd = os.path.join(p, "sessions")
        if os.path.isdir(sd) and (os.path.isfile(os.path.join(p, "models.json"))
                                  or os.path.basename(os.path.dirname(os.path.abspath(p))) == "profiles"
                                  or os.path.basename(os.path.abspath(p)) == "agent"):
            p = sd
        return walk_jsonl(p)
    if any(c in p for c in "*?["):
        out = []
        for g in sorted(glob.glob(p, recursive=True)):
            out.extend([g] if os.path.isfile(g) else walk_jsonl(g))
        return out
    return []


def default_sources():
    return [os.path.join(pi_home(), "profiles", "*", "sessions"),
            os.path.join(pi_home(), "agent", "sessions"),
            os.path.expanduser("~/.claude/projects")]


def resolve_sources(sources):
    files, stdin, seen = [], False, set()
    for s in sources:
        if s == "-":
            stdin = True
            continue
        for f in expand_source(s):
            a = os.path.abspath(f)
            if a not in seen:
                seen.add(a)
                files.append(a)
    return files, stdin


def path_meta(path, label=None):
    """(round, step, profile) for a source path."""
    if path.startswith("<stdin"):
        return (label or "stdin"), "", None
    base = os.path.basename(path)
    parts = base[:-6].split("_") if base.endswith(".jsonl") else base.split("_")
    profile = None
    real = os.path.realpath(path)
    prof_root = os.path.realpath(os.path.join(pi_home(), "profiles")) + os.sep
    agent_root = os.path.realpath(os.path.join(pi_home(), "agent")) + os.sep
    if real.startswith(prof_root):
        profile = real[len(prof_root):].split(os.sep)[0]
    elif real.startswith(agent_root):
        profile = "agent"
    if len(parts) >= 3 and parts[0].startswith("R"):
        return parts[0], parts[1], profile
    if profile:
        return profile, "", profile
    comps = real.split(os.sep)
    if "projects" in comps:
        i = len(comps) - 1 - comps[::-1].index("projects")
        if i + 1 < len(comps) - 1:
            return comps[i + 1], "", None
    return os.path.basename(os.path.dirname(real)), "", None


# ---------------------------------------------------------------- context limits
_MODELS_CACHE = {}


def _models_from(path):
    """{(provider, id): contextWindow}; only these two fields are ever kept."""
    if path in _MODELS_CACHE:
        return _MODELS_CACHE[path]
    out = {}
    data = read_json(path, {})
    provs = data.get("providers") if isinstance(data, dict) else None
    if isinstance(provs, dict):
        for pname, pv in provs.items():
            for m in (pv.get("models") or []) if isinstance(pv, dict) else []:
                if isinstance(m, dict) and m.get("id") and isinstance(m.get("contextWindow"), int):
                    out[(pname, m["id"])] = m["contextWindow"]
    _MODELS_CACHE[path] = out
    return out


def lookup_limit(opts, fmt, provider, model, profile):
    """(limit or None, source description)."""
    if opts.get("context_window"):
        return int(opts["context_window"]), "flag"
    model = model or ""
    if fmt == "claude" or model.startswith("claude"):
        if "[1m]" in model:
            return 1000000, "claude-1m"
        return int(opts.get("claude_context_window") or 200000), "claude-default"
    paths = []
    ph = pi_home()
    if profile and profile != "agent":
        paths.append(os.path.join(ph, "profiles", profile, "models.json"))
    paths.append(os.path.join(ph, "agent", "models.json"))
    paths.extend(sorted(glob.glob(os.path.join(ph, "profiles", "*", "models.json"))))
    for p in paths:
        tbl = _models_from(p)
        if (provider, model) in tbl:
            return tbl[(provider, model)], p
    for p in paths:
        for (pv, mid), cw in _models_from(p).items():
            if mid == model:
                return cw, p
    return None, "unknown"


# ---------------------------------------------------------------- parsing
def norm_pi_usage(u):
    i, o, cr, cw = num(u, "input"), num(u, "output"), num(u, "cacheRead"), num(u, "cacheWrite")
    cost = u.get("cost")
    c = cost.get("total") if isinstance(cost, dict) else 0
    return {"input": i, "output": o, "cacheRead": cr, "cacheWrite": cw, "reasoning": num(u, "reasoning"),
            "total": num(u, "totalTokens") or (i + o + cr + cw),
            "cost_reported": float(c) if isinstance(c, (int, float)) else 0.0}


def norm_claude_usage(u):
    i, o = num(u, "input_tokens"), num(u, "output_tokens")
    cr, cw = num(u, "cache_read_input_tokens"), num(u, "cache_creation_input_tokens")
    return {"input": i, "output": o, "cacheRead": cr, "cacheWrite": cw,
            "reasoning": num(u.get("output_tokens_details") or {}, "thinking_tokens"),
            "total": i + o + cr + cw, "cost_reported": 0.0}


def set_prompt(ctx, text):
    ctx["ph"] = sha(text) if text else ""
    ctx["seq"] = 0


def parse_obj(obj, ctx):
    """Turn one JSON line into 0..n partial records (dicts). ctx persists across polls."""
    t = obj.get("type")
    if t == "session":
        ctx["sid"] = obj.get("id") or ctx.get("sid")
        ctx["fmt"] = "pi"
        return []
    if t == "model_change":
        ctx["model"], ctx["provider"] = obj.get("modelId") or ctx.get("model"), obj.get("provider") or ctx.get("provider")
        return []
    if t in ("message_end", "message"):
        m = obj.get("message")
        if not isinstance(m, dict):
            return []
        ctx.setdefault("fmt", "pi")
        role = m.get("role")
        if role == "user":
            set_prompt(ctx, text_of(m.get("content")))
            return []
        u = m.get("usage")
        if not isinstance(u, dict):
            return []
        ts = parse_ts(m.get("timestamp")) or parse_ts(obj.get("timestamp"))
        if role == "assistant":
            if m.get("stopReason") == "pending":
                return []
            ctx["model"], ctx["provider"] = m.get("model") or ctx.get("model"), m.get("provider") or ctx.get("provider")
            seq = ctx.get("seq", 0)
            ctx["seq"] = seq + 1
            stop = m.get("stopReason") or ""
            r = dict(norm_pi_usage(u), kind="main", ctx_ok=True, ts=ts, model=ctx["model"], provider=ctx["provider"],
                     stopReason=stop, error=stop in ("error", "aborted") or bool(m.get("errorMessage")),
                     errorMessage=m.get("errorMessage") or "", prompt_hash=ctx.get("ph", ""), seq=seq,
                     key=m.get("responseId") or "")
            return [r]
        if role == "toolResult":
            return [dict(norm_pi_usage(u), kind="nested", ctx_ok=False, ts=ts, model=m.get("model") or ctx.get("model"),
                         provider=ctx.get("provider"), stopReason="", error=bool(m.get("isError")), errorMessage="",
                         prompt_hash=ctx.get("ph", ""), seq=-1, key="")]
        return []
    if t in ("usage", "compaction", "branch_summary") and isinstance(obj.get("usage"), dict):
        kind = "usage:%s" % (obj.get("kind") or "other") if t == "usage" else t
        return [dict(norm_pi_usage(obj["usage"]), kind=kind, ctx_ok=False, ts=parse_ts(obj.get("timestamp")),
                     model=obj.get("model") or ctx.get("model"), provider=obj.get("provider") or ctx.get("provider"),
                     stopReason="", error=False, errorMessage="", prompt_hash="", seq=-1, key="")]
    if t == "compaction_end" and isinstance(obj.get("result"), dict) and isinstance(obj["result"].get("usage"), dict):
        return [dict(norm_pi_usage(obj["result"]["usage"]), kind="compaction", ctx_ok=False, ts=None,
                     model=ctx.get("model"), provider=ctx.get("provider"), stopReason="", error=False,
                     errorMessage="", prompt_hash="", seq=-1, key="")]
    if t == "auto_retry_start":
        return [{"kind": "event", "event": "retry_start", "attempt": num(obj, "attempt"),
                 "maxAttempts": num(obj, "maxAttempts"), "msg": obj.get("errorMessage") or ""}]
    if t == "auto_retry_end":
        return [{"kind": "event", "event": "retry_end", "success": bool(obj.get("success")),
                 "attempt": num(obj, "attempt"), "msg": obj.get("finalError") or ""}]
    if t == "user" and isinstance(obj.get("message"), dict):
        ctx["fmt"] = "claude"
        ctx["sid"] = obj.get("sessionId") or ctx.get("sid")
        c = obj["message"].get("content")
        has_tool = isinstance(c, list) and any(isinstance(b, dict) and b.get("type") == "tool_result" for b in c)
        if not has_tool and not obj.get("isMeta"):
            txt = text_of(c)
            if txt:
                set_prompt(ctx, txt)
        return []
    if t == "assistant" and isinstance(obj.get("message"), dict):
        m = obj["message"]
        u = m.get("usage")
        ctx["fmt"] = "claude"
        ctx["sid"] = obj.get("sessionId") or ctx.get("sid")
        if not isinstance(u, dict) or m.get("model") == "<synthetic>":
            return []
        key = m.get("id") or obj.get("requestId") or obj.get("uuid") or ""
        if key and key == ctx.get("last_key"):
            return []
        ctx["last_key"] = key
        ctx["model"] = m.get("model") or ctx.get("model")
        seq = ctx.get("seq", 0)
        ctx["seq"] = seq + 1
        err = bool(obj.get("isApiErrorMessage") or obj.get("error"))
        return [dict(norm_claude_usage(u), kind="sidechain" if obj.get("isSidechain") else "main",
                     ctx_ok=not obj.get("isSidechain"), ts=parse_ts(obj.get("timestamp")), model=ctx["model"],
                     provider="anthropic", stopReason=m.get("stop_reason") or "", error=err, errorMessage="",
                     prompt_hash=ctx.get("ph", ""), seq=seq, key=key)]
    return []


# ---------------------------------------------------------------- engine
def new_state():
    return {"version": 1, "files": {}, "seen": [], "totals": {}, "by_round": {}, "by_model": {}, "buckets": {},
            "sessions": {}, "spike_hist": [], "recent_prompts": {}, "alert_counts": {}, "recent_alerts": [],
            "last_poll": 0, "last_update": 0}


def bump(d, k, rec):
    a = d.setdefault(k, {})
    a["calls"] = a.get("calls", 0) + 1
    for f in ("input", "output", "cacheRead", "cacheWrite", "reasoning", "total", "cost_reported", "cost_est"):
        a[f] = a.get(f, 0) + rec[f]
    if rec["error"]:
        a["errors"] = a.get("errors", 0) + 1


def session_status(rem, opts):
    if rem is None:
        return "unknown limit"
    if rem <= opts["critical"]:
        return "critical"
    if rem <= opts["warn"]:
        return "warn"
    return "ok"


class Engine(object):
    def __init__(self, base, name, opts, state=None, persist=True, quiet=False, label=None):
        self.base, self.name, self.opts = base, name, opts
        self.tdir = os.path.join(base, name)
        self.state = state or new_state()
        self.persist, self.quiet, self.label = persist, quiet, label
        self.seen = dict.fromkeys(self.state.get("seen", []))
        self.rows, self.new_alerts, self.meta = [], [], {}
        self.changed = False

    # ---- reading
    def ingest_file(self, path):
        try:
            st = os.stat(path)
        except OSError:
            return
        files = self.state["files"]
        fs = files.get(path)
        if fs is None or fs.get("inode") != st.st_ino or st.st_size < fs.get("offset", 0):
            fs = {"inode": st.st_ino, "offset": 0, "ctx": {}}
        fs["size"], fs["mtime"] = st.st_size, st.st_mtime
        files[path] = fs
        if st.st_size == fs["offset"]:
            return
        try:
            with open(path, "rb") as f:
                f.seek(fs["offset"])
                buf = b""
                while True:
                    chunk = f.read(4 << 20)
                    if not chunk:
                        break
                    buf += chunk
                    cut = buf.rfind(b"\n")
                    if cut < 0:
                        continue
                    self.feed(buf[:cut + 1], path, fs["ctx"], fs["offset"])
                    fs["offset"] += cut + 1
                    buf = buf[cut + 1:]
        except OSError as e:
            self.log("read error %s: %s" % (path, e))
        self.changed = True

    def feed(self, data, path, ctx, base_off):
        """Process complete LF-terminated lines in data (bytes starting at file offset base_off)."""
        off = base_off
        for line in data.split(b"\n")[:-1]:
            line_off, off = off, off + len(line) + 1
            line = line.rstrip(b"\r").strip()
            if not line:
                continue
            try:
                obj = json.loads(line.decode("utf-8", "replace"))
            except ValueError:
                continue
            if not isinstance(obj, dict):
                continue
            for rec in parse_obj(obj, ctx):
                self.handle(rec, path, ctx, line_off)

    # ---- per-record
    def handle(self, rec, path, ctx, off):
        if path not in self.meta:
            self.meta[path] = path_meta(path, self.label)
        rnd, step, profile = self.meta[path]
        sid = ctx.get("sid") or os.path.basename(path).replace(".jsonl", "")
        fallback = sha("%s|%s|%d" % (path, ctx.get("sid", "") if path.startswith("<stdin") else "", off), 16, "sha1")
        if rec["kind"] == "event":
            key = "E:" + fallback
            if key in self.seen:
                return
            self.seen[key] = None
            self.handle_event(rec, sid, path, key)
            return
        key = rec.pop("key") or fallback
        if key in self.seen:
            return
        self.seen[key] = None
        o = self.opts
        ts = rec["ts"] or time.time()
        rec.update(ts=ts, ts_iso=iso(ts), task=self.name, session_id=sid, round=rnd, step=step, call_key=key,
                   source_file=path, model=rec.get("model") or "", provider=rec.get("provider") or "",
                   cost_est=round((rec["input"] * o["price_in"] + rec["output"] * o["price_out"] +
                                   rec["cacheRead"] * o["price_cache_read"] +
                                   rec["cacheWrite"] * o["price_cache_write"]) / 1e6, 6))
        st = self.state
        bump(st["totals"], "all", rec)
        if rec["kind"] == "nested":
            bump(st["totals"], "nested", rec)
        bump(st["by_round"], "%s/%s" % (rnd, step) if step else rnd, rec)
        bump(st["by_model"], rec["model"] or "?", rec)
        b = str(int(ts // 600 * 600))
        st["buckets"][b] = st["buckets"].get(b, 0) + rec["total"]
        self.rows.append(rec)
        s = st["sessions"].setdefault(sid, {"file": path, "fmt": ctx.get("fmt", "pi"), "profile": profile,
                                            "calls": 0, "total": 0})
        s["calls"] += 1
        s["total"] += rec["total"]
        s["last_ts"] = max(s.get("last_ts", 0), ts)
        s["file"] = path
        if rec["kind"] in ("main", "sidechain"):
            self.anomalies(rec, s)
        if rec["ctx_ok"]:
            self.context(rec, s, ctx.get("fmt", "pi"), profile)

    def handle_event(self, ev, sid, path, key):
        mx = self.opts["max_retries"]
        if ev["event"] == "retry_end" and not ev["success"]:
            self.alert("retry", sid, path, key, "auto_retry_end success=false (attempt %d): %s"
                       % (ev["attempt"], ev["msg"][:200]), ev["attempt"])
        elif ev["event"] == "retry_start" and ev["attempt"] > mx:
            self.alert("retry", sid, path, key, "auto_retry_start attempt %d > max-retries %d: %s"
                       % (ev["attempt"], mx, ev["msg"][:200]), ev["attempt"])

    def anomalies(self, rec, s):
        o, st = self.opts, self.state
        sid, path, key, total, h = rec["session_id"], rec["source_file"], rec["call_key"], rec["total"], rec["prompt_hash"]
        # spike
        hist = st["spike_hist"]
        prior = hist[-int(o["spike_window"]):]
        if len(prior) >= 5:
            srt = sorted(prior)
            n = len(srt)
            med = srt[n // 2] if n % 2 else (srt[n // 2 - 1] + srt[n // 2]) / 2.0
            if med > 0 and total > o["spike_mult"] * med:
                self.alert("spike", sid, path, key, "call total %d > %.1f x median %d (last %d calls)"
                           % (total, o["spike_mult"], med, n), total)
        if total > o["spike_abs"]:
            self.alert("spike", sid, path, key, "call total %d > spike-abs %d" % (total, o["spike_abs"]), total)
        if total > 0:
            hist.append(total)
            del hist[:-max(int(o["spike_window"]), 5)]
        # duplicate
        if h:
            rp = st["recent_prompts"]
            if rec["seq"] == 0:
                last = rp.get(h)
                if last is not None and abs(rec["ts"] - last) <= o["dup_window"]:
                    self.alert("duplicate", sid, path, key, "same prompt %s within %ds (%.0fs apart)"
                               % (h, o["dup_window"], abs(rec["ts"] - last)), h)
                rp[h] = rec["ts"]
                if len(rp) > 5000:
                    for k in sorted(rp, key=rp.get)[:1000]:
                        del rp[k]
            elif (not s.get("last_err") and s.get("last_hash") == h and rec["input"] > 0
                  and s.get("last_input") == rec["input"]):
                self.alert("duplicate", sid, path, key, "identical consecutive call (prompt %s, input %d)"
                           % (h, rec["input"]), h)
        # ineffective retry
        if h and s.get("err_hash") == h:
            s["retry_n"] = s.get("retry_n", 0) + 1
            if rec["error"] and s.get("last_err") and not s.get("retry_alerted"):
                s["retry_alerted"] = True
                self.alert("retry", sid, path, key, "retry of prompt %s errored again: %s"
                           % (h, (rec.get("errorMessage") or rec["stopReason"])[:200]), s["retry_n"])
            if s["retry_n"] > o["max_retries"] and not s.get("retry_max_alerted"):
                s["retry_max_alerted"] = True
                self.alert("retry", sid, path, key, "%d retries of prompt %s > max-retries %d"
                           % (s["retry_n"], h, o["max_retries"]), s["retry_n"])
            if not rec["error"]:
                for k in ("err_hash", "retry_n", "retry_alerted", "retry_max_alerted"):
                    s.pop(k, None)
        elif rec["error"]:
            s.update(err_hash=h or None, retry_n=0, retry_alerted=False, retry_max_alerted=False)
        s["last_err"], s["last_hash"], s["last_input"] = rec["error"], h, rec["input"]

    def context(self, rec, s, fmt, profile):
        used = rec["input"] + rec["cacheRead"] + rec["cacheWrite"]
        if used <= 0:
            return
        o = self.opts
        limit, lsrc = lookup_limit(o, fmt, rec["provider"], rec["model"], profile)
        rem = round(100.0 - used * 100.0 / limit, 2) if limit else None
        s.update(model=rec["model"], provider=rec["provider"], used=used, limit=limit, limit_source=lsrc,
                 remaining_pct=rem, status=session_status(rem, o), ctx_ts=rec["ts"])
        if rem is None:
            return
        for typ, thr, flag in (("context_warn", o["warn"], "alerted_warn"),
                               ("context_critical", o["critical"], "alerted_crit")):
            if rem <= thr and not s.get(flag):
                s[flag] = True
                self.alert(typ, rec["session_id"], rec["source_file"], rec["call_key"],
                           "上下文剩余 %.1f%% (已用 %d / %d, 模型 %s)，阈值 %g%%" % (rem, used, limit, rec["model"], thr),
                           rem)
            elif rem > thr + o["hysteresis"]:
                s[flag] = False

    # ---- alerts
    def alert(self, typ, sid, path, key, detail, value):
        akey = "A:%s:%s" % (key, typ)
        if akey in self.seen:
            return
        self.seen[akey] = None
        a = {"ts": iso(time.time()), "task": self.name, "type": typ, "session": sid, "file": path,
             "detail": detail, "value": value, "call_key": key}
        self.new_alerts.append(a)
        st = self.state
        st["alert_counts"][typ] = st["alert_counts"].get(typ, 0) + 1
        st["recent_alerts"].append(a)
        del st["recent_alerts"][:-RECENT_ALERTS]
        if not self.persist:
            return
        append(os.path.join(self.tdir, "alerts.jsonl"), jdump(a) + "\n")
        if not self.quiet:
            sys.stderr.write("[ctxwatch][%s][%s] %s session=%s\n" % (self.name, typ, detail, sid))
        if typ.startswith("context_"):
            msg = "[%s] %s 任务 %s 会话 %s：%s。该切换/交接上下文了。" % (local(time.time()), typ, self.name, sid[:12], detail)
            atomic_write(os.path.join(self.tdir, "上下文提醒.txt"), msg + "\n")
            append(os.path.join(self.base, "上下文提醒.txt"), msg + "\n")
            if sys.platform == "darwin" and not self.opts.get("no_notify"):
                safe = msg.replace("\\", "\\\\").replace('"', '\\"')
                try:
                    subprocess.run(["osascript", "-e", 'display notification "%s" with title "ctxwatch"' % safe],
                                   timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                except Exception:
                    pass

    def log(self, msg):
        if not self.quiet:
            sys.stderr.write("[ctxwatch] %s\n" % msg)

    # ---- output
    def finish(self):
        st = self.state
        now = time.time()
        st["last_poll"] = now
        if self.rows or self.new_alerts:
            st["last_update"] = now
        sess = st["sessions"]
        if len(sess) > SESSIONS_MAX:
            for k in sorted(sess, key=lambda k: sess[k].get("last_ts", 0))[:len(sess) - SESSIONS_MAX]:
                del sess[k]
        for k in [k for k in st["buckets"] if int(k) < now - 86400]:
            del st["buckets"][k]
        keys = list(self.seen)
        st["seen"] = keys[-SEEN_MAX:]
        if not self.persist:
            return
        if self.rows:
            jl, sio = [], io.StringIO()
            w = csv.writer(sio)
            cpath = os.path.join(self.tdir, "calls.csv")
            if not os.path.exists(cpath) or os.path.getsize(cpath) == 0:
                w.writerow(CSV_FIELDS)
            for r in self.rows:
                row = dict((f, r.get(f, "")) for f in CSV_FIELDS)
                row["ts"] = r["ts_iso"]
                w.writerow([row[f] for f in CSV_FIELDS])
                jl.append(jdump(dict(row, ts_epoch=r["ts"], seq=r.get("seq"), errorMessage=r.get("errorMessage", ""))))
            append(cpath, sio.getvalue())
            append(os.path.join(self.tdir, "calls.jsonl"), "\n".join(jl) + "\n")
        atomic_write(os.path.join(self.tdir, "state.json"), json.dumps(st, ensure_ascii=False))
        write_status(self.tdir, self.name, st, self.opts)


def status_obj(tdir, name, st, opts):
    sessions = []
    for sid, s in sorted(st["sessions"].items(), key=lambda kv: -kv[1].get("last_ts", 0)):
        if s.get("used") is None:
            continue
        sessions.append({"session": sid, "model": s.get("model"), "used": s.get("used"), "limit": s.get("limit"),
                         "remaining_pct": s.get("remaining_pct"), "status": s.get("status"),
                         "file": s.get("file"), "last_ts": iso(s.get("ctx_ts") or s.get("last_ts", 0)),
                         "calls": s.get("calls", 0)})
    return {"name": name, "updated": iso(st.get("last_update") or 0), "last_poll": iso(st.get("last_poll") or 0),
            "totals": st["totals"].get("all", {}), "nested": st["totals"].get("nested", {}),
            "sessions": sessions, "alert_counts": st["alert_counts"], "recent_alerts": st["recent_alerts"][-10:],
            "by_model": st["by_model"], "by_round": st["by_round"],
            "thresholds": {"warn": opts["warn"], "critical": opts["critical"]}}


def write_status(tdir, name, st, opts):
    so = status_obj(tdir, name, st, opts)
    atomic_write(os.path.join(tdir, "status.json"), json.dumps(so, ensure_ascii=False, indent=1))
    atomic_write(os.path.join(tdir, "summary.md"), render_summary(so, st))


def fmt_n(n):
    return "{:,}".format(int(n or 0))


def render_summary(so, st):
    t = so["totals"]
    L = ["# ctxwatch 汇总：%s" % so["name"], "",
         "更新：%s ｜ 最近轮询：%s" % (so["updated"], so["last_poll"]), "",
         "## 累计", "",
         "| 调用 | input | output | cacheRead | cacheWrite | reasoning | total | 报告费用$ | 估算费用$ | 错误 |",
         "|---|---|---|---|---|---|---|---|---|---|",
         "| %s | %s | %s | %s | %s | %s | %s | %.4f | %.4f | %s |" % (
             fmt_n(t.get("calls")), fmt_n(t.get("input")), fmt_n(t.get("output")), fmt_n(t.get("cacheRead")),
             fmt_n(t.get("cacheWrite")), fmt_n(t.get("reasoning")), fmt_n(t.get("total")),
             t.get("cost_reported", 0), t.get("cost_est", 0), fmt_n(t.get("errors")))]
    if so["nested"]:
        L.append("\n其中 toolResult 嵌套用量：%s tokens（计入累计，不计入上下文）" % fmt_n(so["nested"].get("total")))
    L += ["", "## 会话上下文", "", "| 会话 | 模型 | 已用 | 上限 | 剩余% | 状态 | 时间 |", "|---|---|---|---|---|---|---|"]
    for s in so["sessions"][:30]:
        L.append("| %s | %s | %s | %s | %s | %s | %s |" % (
            s["session"][:20], s["model"], fmt_n(s["used"]), fmt_n(s["limit"]) if s["limit"] else "?",
            "-" if s["remaining_pct"] is None else "%.1f" % s["remaining_pct"], s["status"], s["last_ts"]))
    L += ["", "## 最近一小时（10 分钟一格，本地时间，total tokens）", ""]
    now = time.time()
    cur = int(now // 600 * 600)
    for i in range(5, -1, -1):
        b = cur - i * 600
        v = st["buckets"].get(str(b), 0)
        L.append("- %s  %12s  %s" % (datetime.fromtimestamp(b).strftime("%H:%M"), fmt_n(v), "#" * min(40, int(v ** 0.25))))
    for title, d in (("按轮次/步骤", so["by_round"]), ("按模型", so["by_model"])):
        L += ["", "## " + title, "", "| 键 | 调用 | input | output | total | 估算费用$ |", "|---|---|---|---|---|---|"]
        for k, a in sorted(d.items()):
            L.append("| %s | %s | %s | %s | %s | %.4f |" % (k, a["calls"], fmt_n(a["input"]), fmt_n(a["output"]),
                                                       fmt_n(a["total"]), a["cost_est"]))
    L += ["", "## 告警计数", "", ", ".join("%s=%d" % kv for kv in sorted(so["alert_counts"].items())) or "无",
          "", "## 最近告警", ""]
    for a in reversed(so["recent_alerts"]):
        L.append("- %s [%s] %s（会话 %s）" % (a["ts"], a["type"], a["detail"], str(a["session"])[:16]))
    if not so["recent_alerts"]:
        L.append("无")
    return "\n".join(L) + "\n"


# ---------------------------------------------------------------- task helpers
def task_dir(base, name, create=True):
    d = os.path.join(base, safe_name(name))
    if create:
        os.makedirs(d, exist_ok=True)
    return d


def load_config(base, name):
    if not name:
        return {}
    return read_json(os.path.join(base, safe_name(name), "config.json"), {}) or {}


def resolve_opts(args, config):
    o = {}
    copts = config.get("opts", {}) if isinstance(config, dict) else {}
    for dest, env, typ, default, _ in OPTION_DEFS:
        v = getattr(args, dest, None)
        ev = os.environ.get(env)
        if v is None and ev not in (None, ""):
            try:
                v = ev.lower() not in ("0", "false", "no") if typ is bool else typ(ev)
            except ValueError:
                v = None
        if v is None:
            v = copts.get(dest)
        o[dest] = default if v is None else v
    return o


def given_opts(args):
    return dict((d[0], getattr(args, d[0])) for d in OPTION_DEFS if getattr(args, d[0], None) is not None)


def ingest(base, name, opts, sources, quiet=False, label=None):
    """Incremental ingest of all files (and stdin if '-') into task `name`. Returns (new rows, new alerts)."""
    tdir = task_dir(base, name)
    os.makedirs(base, exist_ok=True)
    files, use_stdin = resolve_sources(sources)
    nrows, nalerts = 0, []

    def batch(fn):
        with TaskLock(tdir):
            st = read_json(os.path.join(tdir, "state.json")) or new_state()
            eng = Engine(base, name, opts, st, quiet=quiet, label=label)
            fn(eng)
            eng.finish()
            return len(eng.rows), eng.new_alerts

    if files or not use_stdin:
        n, a = batch(lambda eng: [eng.ingest_file(f) for f in files])
        nrows += n
        nalerts += a
    if use_stdin:
        fd, buf, off, sctx = sys.stdin.fileno(), b"", 0, {}
        while True:
            chunk = os.read(fd, 1 << 16)
            if chunk:
                buf += chunk
            cut = buf.rfind(b"\n") if chunk else len(buf) - 1
            if not chunk and buf and not buf.endswith(b"\n"):
                buf += b"\n"
                cut = len(buf) - 1
            if cut >= 0 and buf:
                data, buf = buf[:cut + 1], buf[cut + 1:]

                def go(eng, data=data, off=off):
                    eng.feed(data, "<stdin>", sctx, off)
                n, a = batch(go)
                off += len(data)
                nrows += n
                nalerts += a
            if not chunk:
                break
    return nrows, nalerts, files


# ---------------------------------------------------------------- commands
def out(args, human, obj):
    if args.json:
        print(jdump(obj))
    elif not args.q and human:
        print(human)


def cmd_scan(args):
    cfg = load_config(args.base_dir, args.name)
    opts = resolve_opts(args, cfg)
    sources = list(args.source or []) + (["-"] if getattr(args, "stdin", False) else [])
    sources = sources or cfg.get("sources") or default_sources()
    n, alerts, files = ingest(args.base_dir, safe_name(args.name), opts, sources, args.q, getattr(args, "label", None))
    tdir = task_dir(args.base_dir, args.name)
    out(args, "scan %s: %d 个文件, 新增 %d 次调用, 新告警 %d 条 → %s" % (
        safe_name(args.name), len(files), n, len(alerts), os.path.join(tdir, "summary.md")),
        {"name": safe_name(args.name), "files": len(files), "new_calls": n, "new_alerts": alerts})
    return 0


def watch_signature(files):
    sig = []
    for f in files:
        try:
            st = os.stat(f)
            sig.append((f, st.st_ino, st.st_size, st.st_mtime_ns))
        except OSError:
            pass
    return tuple(sig)


def cmd_watch(args):
    name = safe_name(args.name)
    cfg = load_config(args.base_dir, name)
    opts = resolve_opts(args, cfg)
    sources = list(args.source or []) or cfg.get("sources") or default_sources()
    sources = [s for s in sources if s != "-"]
    tdir = task_dir(args.base_dir, name)
    pidf = os.path.join(tdir, "watch.pid")
    other = read_pid(tdir)
    if other and other != os.getpid() and pid_alive(other):
        sys.stderr.write("watcher for %s already running (pid %d)\n" % (name, other))
        return 0
    atomic_write(pidf, "%d\n" % os.getpid())
    stop = []

    def on_sig(signum, frame):
        stop.append(signum)
    signal.signal(signal.SIGTERM, on_sig)
    signal.signal(signal.SIGINT, on_sig)
    interval = max(0.2, float(opts["interval"]))
    last_sig, idle = None, 0
    print("[%s] watch %s start pid=%d interval=%gs sources=%s" % (local(time.time()), name, os.getpid(),
                                                                 interval, sources), flush=True)
    try:
        while not stop:
            files, _ = resolve_sources(sources)
            sig = watch_signature(files)
            if sig != last_sig:
                n, alerts, _ = ingest(args.base_dir, name, opts, sources, args.q)
                last_sig, idle = sig, 0
                if n or alerts:
                    print("[%s] +%d calls, %d alerts" % (local(time.time()), n, len(alerts)), flush=True)
            else:
                idle += 1
                if idle % 10 == 0:  # heartbeat for `status`
                    with TaskLock(tdir):
                        st = read_json(os.path.join(tdir, "state.json"))
                        if st:
                            st["last_poll"] = time.time()
                            atomic_write(os.path.join(tdir, "state.json"), json.dumps(st, ensure_ascii=False))
                            write_status(tdir, name, st, opts)
            end = time.time() + interval
            while not stop and time.time() < end:
                time.sleep(min(0.2, max(0.01, end - time.time())))
    finally:
        if read_pid(tdir) == os.getpid():
            try:
                os.remove(pidf)
            except OSError:
                pass
        print("[%s] watch %s stopped" % (local(time.time()), name), flush=True)
    return 0


def cmd_start(args):
    name = safe_name(args.name)
    tdir = task_dir(args.base_dir, name)
    pid = read_pid(tdir)
    if pid and pid_alive(pid):
        out(args, "%s 已在运行 (pid %d)" % (name, pid), {"name": name, "pid": pid, "already_running": True})
        return 0
    cfg = load_config(args.base_dir, name)
    copts = dict(cfg.get("opts", {}))
    copts.update(given_opts(args))
    srcs = [os.path.abspath(os.path.expanduser(s)) if os.path.exists(os.path.expanduser(s)) else s
            for s in (args.source or [])]
    srcs = [s for s in srcs if s != "-"]
    cfg = {"name": name, "sources": srcs or cfg.get("sources") or default_sources(), "opts": copts,
           "created": iso(time.time())}
    atomic_write(os.path.join(tdir, "config.json"), json.dumps(cfg, ensure_ascii=False, indent=1))
    logp = os.path.join(tdir, "watch.log")
    if os.path.exists(logp) and os.path.getsize(logp) > 5 << 20:
        os.replace(logp, logp + ".1")
    with open(logp, "ab") as log:
        p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--base-dir", args.base_dir,
                              "watch", "--name", name], stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                             start_new_session=True, close_fds=True, cwd="/")
    atomic_write(os.path.join(tdir, "watch.pid"), "%d\n" % p.pid)
    time.sleep(0.3)
    if p.poll() is not None:
        sys.stderr.write("watcher exited immediately (code %s), see %s\n" % (p.returncode, logp))
        return 1
    out(args, "%s 已启动 pid %d（日志 %s）" % (name, p.pid, logp), {"name": name, "pid": p.pid})
    return 0


def all_tasks(base):
    try:
        return sorted(d for d in os.listdir(base) if os.path.isdir(os.path.join(base, d))
                      and (os.path.exists(os.path.join(base, d, "state.json"))
                           or os.path.exists(os.path.join(base, d, "config.json"))))
    except OSError:
        return []


def cmd_stop(args):
    if not args.all and not args.name:
        sys.stderr.write("need --name or --all\n")
        return 1
    names = all_tasks(args.base_dir) if args.all else [safe_name(args.name)]
    res = []
    for name in names:
        tdir = os.path.join(args.base_dir, name)
        pid = read_pid(tdir)
        stopped = False
        if pid and pid_alive(pid):
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass
            for _ in range(50):
                if not pid_alive(pid):
                    break
                time.sleep(0.1)
            stopped = not pid_alive(pid)
        try:
            os.remove(os.path.join(tdir, "watch.pid"))
        except OSError:
            pass
        res.append({"name": name, "pid": pid, "stopped": stopped})
        if not args.json and not args.q:
            print("%s: %s" % (name, ("已停止 pid %d" % pid) if stopped else
                              ("pid %d 仍在运行" % pid if pid and pid_alive(pid) else "未在运行")))
    if args.json:
        print(jdump(res))
    return 0


def task_status(base, name):
    tdir = os.path.join(base, name)
    so = read_json(os.path.join(tdir, "status.json"), {}) or {"name": name, "sessions": [], "totals": {},
                                                             "alert_counts": {}}
    pid = read_pid(tdir)
    so["pid"] = pid or None
    so["running"] = bool(pid and pid_alive(pid))
    return so


def cmd_status(args):
    names = [safe_name(args.name)] if args.name else all_tasks(args.base_dir)
    res = [task_status(args.base_dir, n) for n in names]
    if args.json:
        print(jdump(res if not args.name else (res[0] if res else {})))
    elif not args.q:
        if not res:
            print("（%s 下没有任务）" % args.base_dir)
        for so in res:
            t = so.get("totals", {})
            print("[%s] %s pid=%s 最近轮询=%s 调用=%s total=%s 告警=%s" % (
                so["name"], "运行中" if so["running"] else "已停止", so.get("pid") or "-", so.get("last_poll", "-"),
                t.get("calls", 0), fmt_n(t.get("total")), jdump(so.get("alert_counts", {}))))
            for s in so.get("sessions", [])[:10]:
                print("  %-24s %-26s %10s / %-10s 剩余 %s%% [%s]" % (
                    str(s["session"])[:24], s.get("model"), fmt_n(s.get("used")),
                    fmt_n(s.get("limit")) if s.get("limit") else "?",
                    "-" if s.get("remaining_pct") is None else "%.1f" % s["remaining_pct"], s.get("status")))
    if args.exit_code and any(s.get("status") in ("warn", "critical") for so in res for s in so.get("sessions", [])):
        return 2
    return 0


def cmd_check(args):
    cfg = load_config(args.base_dir, args.name)
    opts = resolve_opts(args, cfg)
    sources = list(args.source or []) or cfg.get("sources") or default_sources()
    files, use_stdin = resolve_sources(sources)
    if args.name:
        name = safe_name(args.name)
        ingest(args.base_dir, name, opts, sources, args.q)
        st = read_json(os.path.join(args.base_dir, name, "state.json")) or new_state()
        fset = set(files)
        cand = [(k, s) for k, s in st["sessions"].items() if s.get("used") and (not fset or s.get("file") in fset)]
        if not cand:
            cand = [(k, s) for k, s in st["sessions"].items() if s.get("used")]
    else:
        name = None
        eng = Engine(args.base_dir, "check", opts, persist=False, quiet=True)
        if files:
            latest = max(files, key=lambda f: os.stat(f).st_mtime if os.path.exists(f) else 0)
            eng.ingest_file(latest)
        elif use_stdin:
            eng.feed(sys.stdin.buffer.read().rstrip(b"\n") + b"\n", "<stdin>", {}, 0)
        else:
            return check_fail(args, "no source files found")
        cand = [(k, s) for k, s in eng.state["sessions"].items() if s.get("used")]
    if not cand:
        return check_fail(args, "no usage found in source")
    sid, s = max(cand, key=lambda kv: kv[1].get("ctx_ts") or kv[1].get("last_ts", 0))
    limit = s.get("limit")
    if not limit:
        lim2, _ = lookup_limit(opts, s.get("fmt"), s.get("provider"), s.get("model"), s.get("profile"))
        limit = lim2
    if not limit:
        return check_fail(args, "unknown limit for model %s (use --context-window N)" % s.get("model"),
                          {"session": sid, "model": s.get("model"), "used": s.get("used"), "status": "unknown limit"})
    rem = round(100.0 - s["used"] * 100.0 / limit, 2)
    status = session_status(rem, opts)
    res = {"name": name, "session": sid, "model": s.get("model"), "used": s["used"], "limit": limit,
           "remaining_pct": rem, "status": status}
    out(args, "%s 会话 %s 模型 %s：已用 %s / %s，剩余 %.1f%% [%s]" % (
        name or "-", sid[:16], s.get("model"), fmt_n(s["used"]), fmt_n(limit), rem, status), res)
    return 2 if rem <= opts["warn"] else 0


def check_fail(args, msg, extra=None):
    if args.json:
        print(jdump(dict(extra or {}, error=msg, status=(extra or {}).get("status", "error"))))
    else:
        sys.stderr.write("ctxwatch check: %s\n" % msg)
    return 1


def cmd_tokens(args):
    if args.source:
        name = safe_name(args.name)
        cfg = load_config(args.base_dir, name)
        ingest(args.base_dir, name, resolve_opts(args, cfg), args.source, args.q)
    names = [safe_name(args.name)] if (args.name or args.source) else all_tasks(args.base_dir)
    res = []
    for n in names:
        so = task_status(args.base_dir, n)
        res.append({"name": n, "totals": so.get("totals", {}), "nested": so.get("nested", {}),
                    "by_model": so.get("by_model", {}), "alert_counts": so.get("alert_counts", {})})
    if args.json:
        print(jdump(res))
    elif not args.q:
        for r in res:
            t = r["totals"]
            print("[%s] 调用 %s ｜ input %s output %s cacheRead %s cacheWrite %s ｜ total %s ｜ 报告费用 $%.4f 估算 $%.4f ｜ 错误 %s" % (
                r["name"], t.get("calls", 0), fmt_n(t.get("input")), fmt_n(t.get("output")), fmt_n(t.get("cacheRead")),
                fmt_n(t.get("cacheWrite")), fmt_n(t.get("total")), t.get("cost_reported", 0), t.get("cost_est", 0),
                t.get("errors", 0)))
            for m, a in sorted(r["by_model"].items()):
                print("    %-30s 调用 %d total %s" % (m, a["calls"], fmt_n(a["total"])))
            print("    异常：%s" % (", ".join("%s=%d" % kv for kv in sorted(r["alert_counts"].items())) or "无"))
    return 0


def cmd_alerts(args):
    names = [safe_name(args.name)] if args.name else all_tasks(args.base_dir)
    try:
        since = parse_since(args.since) if args.since else None
    except ValueError as e:
        sys.stderr.write("%s\n" % e)
        return 1
    types = set(t for x in (args.type or []) for t in x.split(","))
    res = []
    for n in names:
        try:
            with open(os.path.join(args.base_dir, n, "alerts.jsonl"), encoding="utf-8") as f:
                for line in f:
                    try:
                        a = json.loads(line)
                    except ValueError:
                        continue
                    if types and a.get("type") not in types:
                        continue
                    if since and (parse_ts(a.get("ts")) or 0) < since:
                        continue
                    res.append(a)
        except OSError:
            pass
    if args.json:
        print(jdump(res))
    elif not args.q:
        for a in res:
            print("%s [%s] %-16s %s（会话 %s）" % (a["ts"], a["task"], a["type"], a["detail"], str(a["session"])[:16]))
        if not res:
            print("无告警")
    return 0


def cmd_list(args):
    res = []
    for n in all_tasks(args.base_dir):
        so = task_status(args.base_dir, n)
        res.append({"name": n, "running": so["running"], "pid": so.get("pid"), "updated": so.get("updated"),
                    "last_poll": so.get("last_poll")})
    if args.json:
        print(jdump(res))
    elif not args.q:
        for r in res:
            print("%-20s %-6s pid=%-7s 更新=%s 轮询=%s" % (r["name"], "运行中" if r["running"] else "已停止",
                                                     r["pid"] or "-", r["updated"], r["last_poll"]))
        if not res:
            print("（%s 下没有任务）" % args.base_dir)
    return 0


# ---------------------------------------------------------------- argparse
EPILOG = {
    "start": "例：ctxwatch start --name mybot --source myprofile --warn 25\n    ctxwatch start --name me --source claude --interval 60",
    "watch": "例：ctxwatch watch --name t1 --source '~/raw/*.jsonl' --interval 10",
    "scan": "例：ctxwatch scan --name t1 --source 'raw/R1_*.jsonl'\n    pi --mode json \"任务\" | tee raw.jsonl | ctxwatch scan --name t1 --stdin --label R1",
    "check": "例：ctxwatch check --name t1 --source myprofile ; echo $?   # 0 正常 / 2 剩余<=warn / 1 出错\n    ctxwatch --json check --source ~/.claude/projects --context-window 1000000",
    "status": "例：ctxwatch status ; ctxwatch status --name t1 --exit-code",
    "tokens": "例：ctxwatch tokens --name t1 ; ctxwatch tokens --name t1 --source raw/",
    "alerts": "例：ctxwatch alerts --since 1h ; ctxwatch alerts --name t1 --type context_warn,retry",
    "stop": "例：ctxwatch stop --name t1 ; ctxwatch stop --all",
    "list": "例：ctxwatch list",
}


def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--base-dir", default=argparse.SUPPRESS, help="output base dir (env CTXWATCH_HOME)")
    common.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="machine output on stdout")
    common.add_argument("-q", action="store_true", default=argparse.SUPPRESS, help="quiet")
    p = argparse.ArgumentParser(prog="ctxwatch", description=__doc__.split("\n\n")[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter,
                                epilog="\n".join(EPILOG.values()))
    p.add_argument("--base-dir", default=None, help="output base dir (env CTXWATCH_HOME; default %s)" % default_base())
    p.add_argument("--json", action="store_true", default=False, help="machine-readable JSON on stdout")
    p.add_argument("-q", action="store_true", default=False, help="quiet: no human stdout / stderr alerts")
    sub = p.add_subparsers(dest="cmd", metavar="<command>")
    helps = {"start": "start detached background watcher", "watch": "foreground watch loop",
             "scan": "one-shot incremental ingest + summary", "check": "report most recent session context (exit 0/2/1)",
             "status": "show tasks/sessions from status.json", "tokens": "cumulative tokens/cost + anomalies",
             "alerts": "list alerts", "stop": "stop watcher(s)", "list": "list tasks"}
    sp = {}
    for c in ["start", "watch", "scan", "check", "status", "tokens", "alerts", "stop", "list"]:
        sp[c] = sub.add_parser(c, parents=[common], help=helps[c], description=helps[c], epilog=EPILOG[c],
                               formatter_class=argparse.RawDescriptionHelpFormatter)
    for c in ["start", "watch", "scan", "check", "tokens"]:
        sp[c].add_argument("--name", default="default" if c in ("start", "watch", "scan") else None, help="task name")
        sp[c].add_argument("--source", action="append",
                           help="file | dir | glob | pi profile (myprofile) | agent | claude | claude-a | - (stdin); repeatable")
        for dest, env, typ, default, hlp in OPTION_DEFS:
            flag = "--" + dest.replace("_", "-")
            if typ is bool:
                sp[c].add_argument(flag, action="store_true", default=None, help="%s (env %s)" % (hlp, env))
            else:
                sp[c].add_argument(flag, type=typ, default=None, help="%s (env %s, default %s)" % (hlp, env, default))
    sp["scan"].add_argument("--stdin", action="store_true", help="read JSONL from stdin (same as --source -)")
    sp["scan"].add_argument("--label", help="round label for stdin records")
    for c in ["status", "alerts"]:
        sp[c].add_argument("--name", help="task name (default: all)")
    sp["status"].add_argument("--exit-code", action="store_true", help="exit 2 if any session at/below warn")
    sp["alerts"].add_argument("--since", help="1h | 30m | 2d | ISO time")
    sp["alerts"].add_argument("--type", action="append", help="filter: %s (comma ok)" % ",".join(ALERT_TYPES))
    sp["stop"].add_argument("--name", help="task name")
    sp["stop"].add_argument("--all", action="store_true", help="stop all watchers")
    return p


def main(argv=None):
    p = build_parser()
    args = p.parse_args(argv)
    if not args.cmd:
        p.print_help()
        return 1
    args.base_dir = os.path.abspath(os.path.expanduser(args.base_dir or default_base()))
    fn = {"start": cmd_start, "watch": cmd_watch, "scan": cmd_scan, "check": cmd_check, "status": cmd_status,
          "tokens": cmd_tokens, "alerts": cmd_alerts, "stop": cmd_stop, "list": cmd_list}[args.cmd]
    try:
        return fn(args)
    except KeyboardInterrupt:
        return 1
    except Exception as e:  # report, never traceback-spam bots
        sys.stderr.write("ctxwatch %s: error: %s\n" % (args.cmd, e))
        if os.environ.get("CTXWATCH_DEBUG"):
            raise
        return 1


if __name__ == "__main__":
    sys.exit(main())
