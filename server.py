"""Agent Harness: a local web dashboard for the owner and the agents.

- Inbox: agents post questions (yes/no, multiple choice, reviews with media); the owner answers
  with one tap. Agents collect their answers with harness.py.
- Board: what each agent says it is doing, the GPU/build locks, worktrees, processes, disk.

Stdlib only (no pip installs). Run:  python server.py   (binds 0.0.0.0:8765)
Auth: a random token in harness.token; open http://<pc-ip>:8765/?t=<token> once per device and it
is kept in a cookie. Requests from this machine (127.0.0.1) need no token, so harness.py works
without one.

Board + perf (12-05): the Board tab's tickets (board.py, /api/board*) and the DawnTown perf tracker
(perf.py, /api/perf*; the engine posts runs, or drops files that perf_import_loop picks up).

Projects: every board event, inbox item, status row and job carries a `project` (default
config.DEFAULT_PROJECT, which keeps the harness's original behaviour). Other projects live in the
`projects` table, each with a LEAD agent the owner talks to; the lead manages its own team through
/api/team, which refuses to touch another project's agents.
"""

import ctypes
import json
import mimetypes
import os
import re
import secrets
import sqlite3
import subprocess
import threading
import time
from http import cookies
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import agents_view
import board
import config
import builds
import perf
import quota
import scratch

HERE = os.path.dirname(os.path.abspath(__file__))
# HARNESS_DB: run a test copy of the server against a copy of the database (the job host keeps its own path)
DB_PATH = os.environ.get("HARNESS_DB") or os.path.join(HERE, "harness.db")
if os.environ.get("HARNESS_DB"):
    builds.DB_PATH = DB_PATH
TOKEN_PATH = os.path.join(HERE, "harness.token")
STATIC = os.path.join(HERE, "static")
UPLOADS = os.path.join(HERE, "uploads")   # screenshots pasted into an agent chat; agents open them with Read
UPLOAD_TYPES = {"image/png": "png", "image/jpeg": "jpg", "image/webp": "webp", "image/gif": "gif"}
PORT = config.CFG["port"]
REPO = config.CFG["repo"]
LOCK_DIR = config.CFG["lockDir"]
# Only files under these roots can be served as media (read-only).
MEDIA_ROOTS = [os.path.normcase(os.path.abspath(p)) for p in config.CFG["mediaRoots"]]
WATCHED_PROCS = tuple(config.CFG["watchedProcesses"])

_db_lock = threading.Lock()


def token():
    if not os.path.exists(TOKEN_PATH):
        with open(TOKEN_PATH, "w") as f:
            f.write(secrets.token_urlsafe(18))
    with open(TOKEN_PATH) as f:
        return f.read().strip()


def db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    # WAL + synchronous=NORMAL: a commit no longer waits for an fsync, which took 2.5-5 s per write
    # while builds kept the disk busy (an inbox answer took 39 s to reach its agent). WAL keeps the
    # database consistent; at worst the last commits before a power cut are lost.
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db():
    with db() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS projects(
            name TEXT PRIMARY KEY, root TEXT NOT NULL, lead TEXT NOT NULL, created REAL)""")
        c.executescript("""
        CREATE TABLE IF NOT EXISTS items(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agent TEXT NOT NULL,          -- who asks
            kind TEXT NOT NULL,           -- yesno | choice | review | info
            title TEXT NOT NULL,
            body TEXT DEFAULT '',
            options TEXT DEFAULT '[]',    -- JSON list of strings
            media TEXT DEFAULT '[]',      -- JSON list of absolute paths
            recommend TEXT DEFAULT '',    -- the asker's pick, shown as a hint
            priority INTEGER DEFAULT 1,   -- 0 low, 1 normal, 2 urgent
            status TEXT DEFAULT 'open',   -- open | answered | delivered | withdrawn
            answer TEXT DEFAULT '',
            note TEXT DEFAULT '',
            created REAL, answered REAL, delivered REAL
        );
        CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            t REAL, agent TEXT, kind TEXT,  -- gate | lock | answer | build | note | loop
            text TEXT, status TEXT DEFAULT ''  -- ok | fail | run | ''
        );
        CREATE TABLE IF NOT EXISTS agents(
            name TEXT PRIMARY KEY,
            state TEXT DEFAULT '',        -- working | blocked | idle | waiting
            task TEXT DEFAULT '',
            detail TEXT DEFAULT '',
            updated REAL
        );
        """)
        builds.add_project_columns(c)
        c.execute("CREATE INDEX IF NOT EXISTS events_project_t ON events(project, t)")
        board.init_db(c)    # (12-05) tickets + ticket_events
        perf.init_db(c)     # (12-05) perf_runs


def rows(sql, args=()):
    with _db_lock, db() as c:
        return [dict(r) for r in c.execute(sql, args).fetchall()]


def execute(sql, args=()):
    with _db_lock, db() as c:
        cur = c.execute(sql, args)
        return cur.lastrowid


def log_event(agent, kind, text, status="", project=None):
    execute("INSERT INTO events(t,agent,kind,text,status,project) VALUES(?,?,?,?,?,?)",
            (time.time(), agent, kind, text, status, project or DEFAULT_PROJECT))


# ---------------------------------------------------------------- projects

DEFAULT_PROJECT = config.DEFAULT_PROJECT


def projects():
    """The default project (from harness.config.json, never stored) first, then the created ones."""
    default = {"name": DEFAULT_PROJECT, "root": config.CFG["defaultCwd"], "lead": config.CFG["coordinator"],
               "created": 0, "default": True}
    return [default] + rows("SELECT * FROM projects ORDER BY created")


def project(name):
    return next((p for p in projects() if p["name"] == (name or DEFAULT_PROJECT)), None)


def _valid_name(name):
    return bool(name) and name.replace("-", "").replace("_", "").isalnum()


def lead_prompt(p):
    h = HERE.replace("\\", "/")
    return f"""You are {p['lead']}, the LEAD agent of the harness project "{p['name']}". The project folder is {p['root']} \
(your working directory). If it has a CLAUDE.md, read it first and follow it.

Your role: the owner ({config.CFG['ownerName']}) talks to you in this chat. You plan the work, create and coordinate the \
worker agents of this project, and report progress -- as the {config.CFG['coordinator']} coordinates {DEFAULT_PROJECT}. You have no authority over any \
other project's agents: the harness refuses cross-project actions.

Harness CLI: python "{h}/harness.py" <command>. Your environment names your project and you (HARNESS_PROJECT={p['name']}, \
HARNESS_AGENT={p['lead']}), so everything you post is scoped to {p['name']}.
- Board: harness.py event --agent {p['lead']} --kind note|gate|done|blocked [--status ok|fail|run] --text "..."
- Ask the owner (he answers in the harness inbox): harness.py ask --agent {p['lead']} --title "..." --kind yesno|choice [--options ...]
- Your team (this project's agents only):
    harness.py team                                            list them with their state
    harness.py team-new --name <Name> --prompt "<first task>"  [--cwd <folder inside the project>] [--color #rrggbb]
    harness.py team-send --name <Name> --text "..."
    harness.py team-enable --name <Name> / harness.py team-disable --name <Name>   (a disabled agent's messages wait for enable)
  Workers get the same environment; tell each one that you are its lead and that it reports to you with team-send.
- Long commands that must survive your shell: harness.py run --agent {p['lead']} --cwd <dir> --cmd "..." [--wait]. Plain \
command jobs only: cmake builds, --gpu jobs, gpu.lock and build-lock belong to {DEFAULT_PROJECT} and are refused for this project.
The machine is shared with other projects' agents: keep heavy jobs few and short.

Reply in one line that you are online, then wait for the owner's first instructions."""


def lock_watcher():
    """Logs every lock take/release as an event, whether or not a page is open."""
    prev = {}
    while True:
        try:
            cur = {l["lock"]: l["what"] for l in probe_locks()}
            for name in set(prev) | set(cur):
                if prev.get(name) != cur.get(name):
                    if prev.get(name):
                        log_event(prev[name].split("|")[0].strip(), "lock", f"released {name}", "")
                    if cur.get(name):
                        who, _, what = cur[name].partition("|")
                        log_event(who.strip(), "lock", f"took {name}: {what.rsplit('|', 1)[0].strip()}", "run")
            prev = cur
        except Exception:
            pass
        time.sleep(5)


# ---------------------------------------------------------------- system probes (cached)

_cache = {}


_refreshing = set()
_refresh_lock = threading.Lock()


def _refresh(key, fn):
    try:
        val = fn()
    except Exception as e:  # a probe must never take the page down
        val = {"error": str(e)}
    _cache[key] = (time.time(), val)
    with _refresh_lock:
        _refreshing.discard(key)


def cached(key, seconds, fn):
    """Stale-while-revalidate, single-flight: a stale value is returned AT ONCE and refreshed on a
    background thread, never inside the request. The worktree probe runs git in every worktree
    (~11 s with builds running), and computing it inline made /api/state time out for every
    client -- harness.py included -- once a minute."""
    hit = _cache.get(key)
    now = time.time()
    if hit and now - hit[0] < seconds:
        return hit[1]
    with _refresh_lock:
        start = key not in _refreshing
        if start:
            _refreshing.add(key)
    if hit:
        if start:
            threading.Thread(target=_refresh, args=(key, fn), daemon=True).start()
        return hit[1]
    if start:
        _refresh(key, fn)           # first ever call: nothing stale to serve
    hit = _cache.get(key)
    return hit[1] if hit else []


def _run(args, cwd=None, timeout=20):
    r = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout,
                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return r.stdout


def probe_locks():
    out = []
    if not os.path.isdir(LOCK_DIR):
        return out
    for name in sorted(os.listdir(LOCK_DIR)):
        if not name.endswith(".lock"):
            continue
        p = os.path.join(LOCK_DIR, name)
        try:
            text = open(p, encoding="utf-8", errors="replace").read().strip()
        except OSError:
            continue
        holder = text.split("|")[0].strip() if text else "?"
        out.append({"lock": name[:-5], "holder": holder, "what": text,
                    "minutes": round((time.time() - os.path.getmtime(p)) / 60)})
    return out


def probe_worktrees(repo=None):
    repo = repo or REPO
    if not repo or not os.path.exists(os.path.join(repo, ".git")):
        return []
    txt = _run(["git", "-C", repo, "worktree", "list", "--porcelain"])
    trees, cur = [], {}
    for line in txt.splitlines():
        if line.startswith("worktree "):
            cur = {"path": line[9:]}
            trees.append(cur)
        elif line.startswith("branch "):
            cur["branch"] = line[7:].replace("refs/heads/", "")
        elif line.startswith("HEAD "):
            cur["head"] = line[5:12]
    for t in trees:
        log = _run(["git", "-C", t["path"], "log", "-1", "--format=%cr|%s"]).strip()
        t["age"], _, t["subject"] = log.partition("|")
        ahead = _run(["git", "-C", t["path"], "rev-list", "--count", "main..HEAD"]).strip()
        t["ahead"] = int(ahead) if ahead.isdigit() else 0
        # --no-optional-locks: a plain `git status` refreshes the index and takes index.lock, which
        # collides with the agents' own commits in that worktree.
        dirty = _run(["git", "--no-optional-locks", "-C", t["path"], "status", "--porcelain", "-uno"]).strip()
        t["dirty"] = len(dirty.splitlines()) if dirty else 0
    return trees


class _MEM(ctypes.Structure):
    _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]


def probe_system():
    m = _MEM()
    m.dwLength = ctypes.sizeof(_MEM)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
    free = ctypes.c_ulonglong()
    ctypes.windll.kernel32.GetDiskFreeSpaceExW(config.CFG["disk"], None, None, ctypes.byref(free))
    procs = {}
    for line in _run(["tasklist", "/fo", "csv", "/nh"]).splitlines():
        name = line.split('","')[0].strip('"')
        if name in WATCHED_PROCS:
            procs[name] = procs.get(name, 0) + 1
    gb = 1024 ** 3
    return {"diskFreeGB": round(free.value / gb, 1),
            "ramFreeGB": round(m.ullAvailPhys / gb, 1), "ramTotalGB": round(m.ullTotalPhys / gb, 1),
            "commitFreeGB": round(m.ullAvailPageFile / gb, 1),
            "commitTotalGB": round(m.ullTotalPageFile / gb, 1),
            "procs": procs}


def state(proj=None):
    """Everything the dashboard shows, scoped to one project (machine, quota and locks are machine-wide)."""
    p = project(proj) or project(DEFAULT_PROJECT)
    name = p["name"]
    repo = REPO if p.get("default") else p["root"]
    return {
        "now": time.time(),
        "config": config.public(),
        "project": p,
        "projects": projects(),
        # the tab bar shows each OTHER project's open decisions, so nothing waits unseen behind a tab
        "openByProject": {x["project"]: x["n"] for x in rows("SELECT project, COUNT(*) AS n FROM items WHERE status='open' GROUP BY project")},
        "inbox": rows("SELECT * FROM items WHERE status='open' AND project=? ORDER BY priority DESC, created", (name,)),
        "recent": rows("SELECT * FROM items WHERE status IN ('answered','delivered') AND project=? "
                       "ORDER BY answered DESC LIMIT 30", (name,)),
        "agents": rows("SELECT * FROM agents WHERE project=? ORDER BY name", (name,)),
        "events": rows("SELECT * FROM events WHERE project=? ORDER BY t DESC LIMIT 60", (name,)),
        "builds": builds.listing(30, name),
        "quota": quota.snapshot(),
        "agentCards": agents_view.agents(name),
        "buildSettings": builds.settings(),
        "locks": cached("locks", 3, probe_locks),
        "worktrees": cached("worktrees:" + (repo or ""), 60, lambda: probe_worktrees(repo)),
        "system": cached("system", 10, probe_system),
        # (12-03) per-agent disk scratch quota (measured by the job host); the Disk panel is the default project's
        "scratch": _scratch_snapshot() if p.get("default") else None,
    }


def _scratch_snapshot():
    try:
        return scratch.snapshot(builds.settings())
    except Exception as e:   # never take the page down over the disk panel
        return {"error": str(e)[:200], "agents": [], "unowned": []}


def create_project(b):
    name, root = (b.get("name") or "").strip(), (b.get("root") or "").strip()
    if not _valid_name(name):
        return 400, {"error": "name: letters, digits, - and _ only"}
    if any(p["name"].lower() == name.lower() for p in projects()):
        return 409, {"error": f"project {name} exists"}
    root = os.path.abspath(root) if root else ""
    if not root or not os.path.isdir(root):
        return 400, {"error": f"folder does not exist: {root or '(empty)'}"}
    lead = (b.get("lead") or "").strip() or name + "Lead"
    if not _valid_name(lead):
        return 400, {"error": "lead name: letters, digits, - and _ only"}
    execute("INSERT INTO projects(name,root,lead,created) VALUES(?,?,?,?)", (name, root, lead, time.time()))
    code, body = agents_view.host("/agents", {"name": lead, "cwd": root, "project": name,
                                              "color": b.get("color") or "#ff6826"}, timeout=120)
    if code != 200:
        execute("DELETE FROM projects WHERE name=?", (name,))
        return code, {"error": f"lead agent {lead} not created: {body.get('error', body)}"}
    agents_view.host(f"/agent/{lead}/send", {"text": lead_prompt(project(name))}, timeout=10)
    log_event("Owner", "note", f"new project {name} at {root}; lead {lead}", "ok", name)
    return 200, project(name)


def team(b):
    """Scoped agent management for agents (a project's lead and its workers). The caller is a hosted agent;
    every target must be in the CALLER's project (taken from the agent host's registry, never from the
    request). Creating, enabling and disabling agents is the lead's; any member may message a teammate.
    A guardrail against mistakes, not a security boundary: localhost is trusted (see the module doc)."""
    act, caller, target = b.get("action", ""), (b.get("caller") or "").strip(), (b.get("name") or "").strip()
    code, cards = agents_view.host("/agents", timeout=10)
    if code != 200:
        return 503, {"error": "agent host is not running"}
    by_name = {a["name"]: a for a in cards}
    me = by_name.get(caller)
    if not me:
        return 403, {"error": f"refused: caller {caller or '(none)'} is not a hosted agent (pass --agent or set HARNESS_AGENT)"}
    p = project(me.get("project"))
    if not p:
        return 403, {"error": f"refused: {caller}'s project {me.get('project')} does not exist"}
    if act == "list":
        return 200, [{k: a.get(k) for k in ("name", "state", "enabled", "queued", "cwd", "lastActivity")}
                     for a in cards if a.get("project") == p["name"]]
    if act in ("create", "enable", "disable") and caller != p["lead"]:
        return 403, {"error": f"refused: only {p['lead']}, the lead of {p['name']}, may {act} agents"}
    if act == "create":
        cwd = os.path.abspath(b.get("cwd") or p["root"])
        root = os.path.normcase(os.path.abspath(p["root"]))
        if os.path.normcase(cwd) != root and not os.path.normcase(cwd).startswith(root + os.sep):
            return 403, {"error": f"refused: {cwd} is outside project {p['name']} ({p['root']})"}
        code, body = agents_view.host("/agents", {"name": target, "cwd": cwd, "project": p["name"],
                                                  "color": b.get("color") or "#5aa2ff"}, timeout=120)
        if code == 200:
            log_event(caller, "note", f"created agent {target}", "ok", p["name"])
            if (b.get("prompt") or "").strip():
                agents_view.host(f"/agent/{target}/send", {"text": f"[From {caller}, lead of project {p['name']}, via the harness] "
                                                                   + b["prompt"].strip()}, timeout=10)
        return code, body
    if act not in ("send", "enable", "disable"):
        return 400, {"error": "action: list | create | send | enable | disable"}
    t = by_name.get(target)
    if not t:
        return 404, {"error": f"no such agent {target}"}
    if (t.get("project") or DEFAULT_PROJECT) != p["name"]:
        return 403, {"error": f"refused: {target} belongs to project {t.get('project') or DEFAULT_PROJECT}, "
                              f"{caller} to {p['name']}; a project's agents act only on their own project"}
    if act == "send":
        text = (b.get("text") or "").strip()
        if not text:
            return 400, {"error": "empty"}
        return agents_view.host(f"/agent/{target}/send", {"text": f"[From {caller} via the harness] {text}"}, timeout=10)
    code, body = agents_view.host(f"/agent/{target}/{act}", {}, timeout=120)
    if code == 200:
        log_event(caller, "note", f"{act}d agent {target}", "ok", p["name"])
    return code, body


# ---------------------------------------------------------------- board + perf (12-05)

def tx(fn):
    """fn(conn) inside the write lock and one transaction."""
    with _db_lock, db() as c:
        return fn(c)


def board_state(proj, agent=None, section=None):
    p = project(proj)
    if not p:
        return 404, {"error": f"no such project {proj}"}
    try:
        agent = board.norm_agent(agent) if agent else None
        section = board.norm_section(section) if section else None
    except ValueError as e:
        return 400, {"error": str(e)}
    tickets = tx(lambda c: board.listing(c, p["name"], agent, section))
    cards = agents_view.agents(p["name"])
    return 200, {"project": p["name"], "sections": list(board.SECTIONS),
                 "columns": board.columns(p, cards, tickets), "tickets": tickets}


def _board_known(p):
    """Agent names a ticket may be assigned to; empty (= any name goes) when no agent list is reachable."""
    names = {a["name"] for a in agents_view.agents(p["name"]) if a.get("name")}
    if names:
        names.add(p["lead"])
        names |= {r["assignee"] for r in rows("SELECT DISTINCT assignee FROM tickets WHERE project=?", (p["name"],))}
    return names - {board.TO_ASSIGN, board.OWNER}


def _board_notify(t, who, verb):
    """(owner 12-05) Tell the assignee when SOMEONE ELSE gives it a ticket (create/move into its column, any section but
    Delivered); a ticket the owner drops in To assign pings the Reviewer. Never raises: the board write already happened."""
    try:
        a, sec = t.get("agent"), t.get("section")
        if not a or a == who or sec == "Delivered" or a == "Owner":
            return
        target = "Reviewer" if a == "ToAssign" else a
        if target == who:
            return
        if a == "ToAssign":
            text = "[Board] New ticket(s) in To assign -- check the Board and assign them."
        else:
            text = ("[Board] Check your column on the Board for new or changed tickets "
                    f"(`python {HERE.replace(chr(92), '/')}/harness.py board list --agent <you>`). "
                    "Order of work: your WIP first, then Backlog by priority (P1 > P2 > P3).")
        agents_view.host(f"/agent/{target}/send", {"text": text}, timeout=10)
    except Exception:
        pass


def board_write(path, b):
    who = str(b.get("by") or "").strip() or "Owner"
    r = _board_write(path, b, who)
    if r[0] == 200 and path in ("/api/board", "/api/board/move") and isinstance(r[1], dict):
        if path == "/api/board" or b.get("agent") not in (None, ""):
            _board_notify(r[1], who, "added" if path == "/api/board" else "moved")
    return r


def _board_write(path, b, who):
    try:
        if path == "/api/board":
            p = project(b.get("project"))
            if not p:
                return 404, {"error": f"no such project {b.get('project')}"}
            known = _board_known(p)
            return 200, tx(lambda c: board.create(c, p["name"], b, who, known))
        tid = int(b.get("id") or 0)
        if path == "/api/board/move":
            t = tx(lambda c: board.get(c, tid, False))
            if not t:
                return 404, {"error": f"no ticket #{tid}"}
            known = _board_known(project(t["project"]) or project(DEFAULT_PROJECT))
            return 200, tx(lambda c: board.move(c, tid, b, who, known))
        if path == "/api/board/edit":
            return 200, tx(lambda c: board.edit(c, tid, b, who))
        if path == "/api/board/delete":
            return 200, tx(lambda c: board.delete(c, tid, who))
    except ValueError as e:
        return 400, {"error": str(e)}
    except LookupError as e:
        return 404, {"error": str(e)}
    return 404, {"error": "not found"}


def perf_add(proj, body, source="api"):
    p = project(proj)
    if not p:
        raise ValueError(f"no such project {proj}")
    return tx(lambda c: perf.add_run(c, p["name"], body, source))


def perf_import_loop():
    """The engine's file fallback (the harness was down when it captured): imports pending runs every
    perfImportSeconds (default 30) from the dirs in perfImportDirs."""
    while True:
        try:
            perf.import_pending(perf_add, lambda text, status, proj: log_event("Perf", "note", text, status, proj))
        except Exception as e:   # a bad folder must never stop the poll
            print(f"[perf import] {e}", flush=True)
        time.sleep(float(config.CFG.get("perfImportSeconds", 30)))


def perf_get(path, q):
    proj = (project(q.get("project", [""])[0]) or {}).get("name")
    if not proj:
        return 404, {"error": f"no such project {q.get('project', [''])[0]}"}
    mode = q.get("mode", [""])[0].lower()
    if mode and mode not in perf.MODES:
        return 400, {"error": "mode: editor or pie"}
    if path == "/api/perf/zones":
        return 200, {"zones": tx(lambda c: perf.zones(c, proj, mode or None))}
    if path == "/api/perf":
        return 200, tx(lambda c: perf.summary(c, proj, mode or "editor"))
    if path == "/api/perf/zone":
        zone = q.get("zone", [""])[0]
        if mode:
            d = tx(lambda c: perf.zone_detail(c, proj, zone, mode))
            return (200, d) if d else (404, {"error": f"no {mode} runs for zone {zone!r}"})
        d = {m: tx(lambda c: perf.zone_detail(c, proj, zone, m)) for m in perf.MODES}
        return (200, dict(d, zone=zone)) if any(d.values()) else (404, {"error": f"no runs for zone {zone!r}"})
    return 404, {"error": "not found"}


# ---------------------------------------------------------------- HTTP

def _media_allowed(path):
    p = os.path.normcase(os.path.abspath(path))
    return any(p == r or p.startswith(r + os.sep) for r in MEDIA_ROOTS) and os.path.isfile(p)


class Handler(BaseHTTPRequestHandler):
    server_version = "AgentHarness/1"

    def log_message(self, fmt, *args):  # keep the console quiet
        pass

    # -- auth: localhost is trusted; anything else needs the token (query once, then cookie)
    def _authed(self, query):
        if self.client_address[0] in ("127.0.0.1", "::1"):
            return True
        tok = token()
        if query.get("t", [""])[0] == tok:
            return True
        c = cookies.SimpleCookie(self.headers.get("Cookie", ""))
        return "pxlh" in c and secrets.compare_digest(c["pxlh"].value, tok)

    def _send(self, code, body=b"", ctype="application/json", extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode()
        elif isinstance(body, str):
            body = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json_body(self):
        n = int(self.headers.get("Content-Length", "0") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if not self._authed(q):
            return self._send(401, "Open the link with ?t=<token> once on this device.", "text/plain")
        extra = {}
        if q.get("t"):
            extra["Set-Cookie"] = f"pxlh={token()}; Path=/; Max-Age=31536000; SameSite=Strict; HttpOnly"
        if u.path in ("/", "/index.html"):
            return self._file(os.path.join(STATIC, "index.html"), extra)
        if u.path.startswith("/static/"):
            p = os.path.abspath(os.path.join(STATIC, u.path[len("/static/"):]))
            if p.startswith(STATIC) and os.path.isfile(p):
                return self._file(p, extra)
            return self._send(404, {"error": "not found"})
        if u.path == "/api/state":
            return self._send(200, state(q.get("project", [""])[0]), extra=extra)
        if u.path == "/api/projects":
            return self._send(200, projects())
        if u.path == "/api/board":
            code, body = board_state(q.get("project", [""])[0], q.get("agent", [""])[0], q.get("section", [""])[0])
            return self._send(code, body)
        if u.path == "/api/board/ticket":
            tid = q.get("id", ["0"])[0]
            t = tx(lambda c: board.get(c, int(tid))) if tid.isdigit() else None
            return self._send(200 if t else 404, t or {"error": "no such ticket"})
        if u.path == "/api/perf" or u.path.startswith("/api/perf/"):
            code, body = perf_get(u.path, q)
            return self._send(code, body)
        if u.path == "/api/answers":
            agent = q.get("agent", [""])[0]
            items = rows("SELECT * FROM items WHERE agent=? AND status='answered' ORDER BY answered", (agent,))
            if q.get("mark", ["1"])[0] == "1" and items:
                execute(f"UPDATE items SET status='delivered', delivered=? WHERE id IN "
                        f"({','.join(str(i['id']) for i in items)})", (time.time(),))
            return self._send(200, items)
        if u.path == "/api/item":
            r = rows("SELECT * FROM items WHERE id=?", (int(q.get("id", ["0"])[0]),))
            return self._send(200 if r else 404, r[0] if r else {"error": "no such item"})
        if u.path.startswith("/agent/"):
            return self._file(os.path.join(STATIC, "agent.html"), extra)
        if u.path.startswith("/uploads/"):
            p = os.path.abspath(os.path.join(UPLOADS, os.path.basename(u.path)))
            if p.startswith(UPLOADS) and os.path.isfile(p):
                return self._file(p, extra)
            return self._send(404, {"error": "not found"})
        if u.path == "/api/agents":
            return self._send(200, agents_view.agents())
        if u.path.startswith("/api/agent/") and u.path.endswith("/events"):
            name = u.path.split("/")[3]
            code, body = agents_view.host(f"/agent/{name}/events?{u.query}", timeout=40)
            if code == 404 or code == 503:
                code, body = agents_view.terminal_events(name, int(q.get("since", ["0"])[0]))
            return self._send(code, body)
        if u.path == "/api/scratch":
            snap = _scratch_snapshot()
            agent = q.get("agent", [""])[0]
            if agent:
                snap["agents"] = [a for a in snap.get("agents", []) if a["agent"] == agent]
            return self._send(200, snap)
        if u.path == "/api/builds":
            return self._send(200, builds.listing(int(q.get("limit", ["40"])[0]), q.get("project", [""])[0] or None))
        if u.path == "/api/build":
            j = builds.get(int(q.get("id", ["0"])[0]))
            return self._send(200 if j else 404, j or {"error": "no such build"})
        if u.path == "/media":
            return self._media(q.get("p", [""])[0])
        return self._send(404, {"error": "not found"})

    do_HEAD = do_GET

    def do_POST(self):
        u = urlparse(self.path)
        if not self._authed(parse_qs(u.query)):
            return self._send(401, {"error": "auth"})
        try:
            b = self._json_body()
        except ValueError:
            return self._send(400, {"error": "bad json"})
        now = time.time()
        if u.path == "/api/upload":
            ext = UPLOAD_TYPES.get(b.get("type", ""))
            if not ext:
                return self._send(400, {"error": "png, jpeg, webp or gif only"})
            import base64
            try:
                data = base64.b64decode(b.get("data", ""), validate=True)
            except ValueError:
                return self._send(400, {"error": "bad base64"})
            if not data or len(data) > 25 * 1024 * 1024:
                return self._send(400, {"error": "empty or over 25 MB"})
            os.makedirs(UPLOADS, exist_ok=True)
            name = time.strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(3) + "." + ext
            with open(os.path.join(UPLOADS, name), "wb") as f:
                f.write(data)
            return self._send(200, {"path": os.path.join(UPLOADS, name), "url": "/uploads/" + name})
        if u.path == "/api/ask":
            kind = b.get("kind", "yesno")
            opts = b.get("options") or {"yesno": ["Yes", "No"], "review": ["Pass", "Fail"],
                                        "info": ["Seen"]}.get(kind, [])
            if not b.get("agent") or not b.get("title") or not opts:
                return self._send(400, {"error": "agent, title and options (or a kind with defaults) required"})
            iid = execute("INSERT INTO items(agent,kind,title,body,options,media,recommend,priority,created,project) "
                          "VALUES(?,?,?,?,?,?,?,?,?,?)",
                          (b["agent"], kind, b["title"], b.get("body", ""), json.dumps(opts),
                           json.dumps(b.get("media", [])), b.get("recommend", ""),
                           int(b.get("priority", 1)), now, b.get("project") or DEFAULT_PROJECT))
            return self._send(200, {"id": iid})
        if u.path == "/api/answer":
            r = rows("SELECT * FROM items WHERE id=?", (int(b.get("id", 0)),))
            if not r:
                return self._send(404, {"error": "no such item"})
            if r[0]["status"] != "open" and not b.get("change"):
                return self._send(409, {"error": "already answered"})
            execute("UPDATE items SET status='answered', answer=?, note=?, answered=?, delivered=NULL WHERE id=?",
                    (b.get("answer", ""), b.get("note", ""), now, r[0]["id"]))
            log_event("Owner", "answer", f"{r[0]['agent']}: {r[0]['title']} -> {b.get('answer', '')}", "ok", r[0]["project"])
            note = (b.get("note") or "").strip()
            code, _ = agents_view.host(f"/agent/{r[0]['agent']}/send", {"text": f"[Owner via harness inbox, item {r[0]['id']}] "
                                       f"{r[0]['title']} -> {b.get('answer', '')}" + (f". Note: {note}" if note else "")}, timeout=10)
            if code == 200:   # hosted agent: delivered into its chat; terminal agents still collect it
                execute("UPDATE items SET status='delivered', delivered=? WHERE id=?", (time.time(), r[0]["id"]))
            return self._send(200, {"ok": True})
        if u.path == "/api/withdraw":
            execute("UPDATE items SET status='withdrawn' WHERE id=? AND status='open'", (int(b.get("id", 0)),))
            return self._send(200, {"ok": True})
        if u.path == "/api/build":
            try:
                jid = builds.submit(b.get("agent", "?"), b.get("tree", ""), b.get("configs", ["Debug"]),
                                    b.get("target", ""), bool(b.get("configure")), b.get("note", ""),
                                    b.get("buildDir", ""), b.get("project"))
            except ValueError as e:
                return self._send(400, {"error": str(e)})
            return self._send(200, {"id": jid})
        if u.path == "/api/run":
            try:
                jid = builds.submit_cmd(b.get("agent", "?"), b.get("cwd", ""), b.get("cmd", ""),
                                        bool(b.get("gpu")), b.get("note", ""), b.get("project"))
            except ValueError as e:
                return self._send(400, {"error": str(e)})
            return self._send(200, {"id": jid})
        if u.path == "/api/agents":
            p = project(b.get("project"))
            if not p:
                return self._send(404, {"error": f"no such project {b.get('project')}"})
            b = dict(b, project=p["name"], cwd=b.get("cwd") or p["root"])
            code, body = agents_view.host("/agents", b, timeout=120)
            if code == 200:
                log_event("Owner", "note", f"new agent {b.get('name')}", "ok", p["name"])
            return self._send(code, body)
        if u.path == "/api/projects":
            code, body = create_project(b)
            return self._send(code, body)
        if u.path.startswith("/api/project/"):
            parts = u.path.split("/")   # ["", "api", "project", name, enable|disable]
            if len(parts) == 5 and parts[4] in ("enable", "disable") and project(parts[3]):
                code, body = agents_view.host(f"/project/{parts[3]}/{parts[4]}", {}, timeout=600)
                if code == 200:
                    log_event("Owner", "note", f"{parts[4]}d every agent of {parts[3]}", "ok", parts[3])
                return self._send(code, body)
            return self._send(404, {"error": "no such project or action"})
        if u.path == "/api/team":
            code, body = team(b)
            return self._send(code, body)
        if u.path == "/api/board" or u.path.startswith("/api/board/"):
            if not isinstance(b, dict):
                return self._send(400, {"error": "body: a JSON object"})
            code, body = board_write(u.path, b)
            return self._send(code, body)
        if u.path == "/api/perf/runs":
            # the contract body has no project: a "project" field or ?project=, else the default project
            proj = (b.get("project") if isinstance(b, dict) else None) or parse_qs(u.query).get("project", [""])[0]
            try:
                rid, dup = perf_add(proj, b)
            except ValueError as e:
                return self._send(400, {"error": str(e)})
            return self._send(200, {"id": rid, "duplicate": dup})
        if u.path.startswith("/api/agent/"):
            parts = u.path.split("/")   # ["", "api", "agent", name, action]
            if len(parts) == 5:
                code, body = agents_view.host(f"/agent/{parts[3]}/{parts[4]}", b, timeout=120)
                return self._send(code, body)
        if u.path == "/api/settings":
            s = builds.save_settings(b)
            log_event("Owner", "note", f"build workers -> {s['buildWorkers']} (2nd needs {s['minCommitGB']} GB commit free)", "ok")
            return self._send(200, s)
        if u.path == "/api/scratch/rescan":
            # the job host re-measures this agent's paths within ~5 s ("*" or no agent = a full pass)
            return self._send(200, {"ok": True, "pending": scratch.request_rescan((b.get("agent") or "").strip() or "*")})
        if u.path == "/api/build/cancel":
            builds.cancel(int(b.get("id", 0)))
            return self._send(200, {"ok": True})
        if u.path == "/api/event":
            if not b.get("agent") or not b.get("text"):
                return self._send(400, {"error": "agent and text required"})
            log_event(b["agent"], b.get("kind", "note"), b["text"], b.get("status", ""), b.get("project"))
            return self._send(200, {"ok": True})
        if u.path == "/api/status":
            if not b.get("agent"):
                return self._send(400, {"error": "agent required"})
            execute("INSERT INTO agents(name,state,task,detail,updated,project) VALUES(?,?,?,?,?,?) "
                    "ON CONFLICT(name) DO UPDATE SET state=excluded.state, task=excluded.task, "
                    "detail=excluded.detail, updated=excluded.updated, project=excluded.project",
                    (b["agent"], b.get("state", ""), b.get("task", ""), b.get("detail", ""), now,
                     b.get("project") or DEFAULT_PROJECT))
            return self._send(200, {"ok": True})
        return self._send(404, {"error": "not found"})

    def _file(self, path, extra=None):
        ctype = mimetypes.guess_type(path)[0] or "application/octet-stream"
        with open(path, "rb") as f:
            self._send(200, f.read(), ctype, extra)

    def _media(self, path):
        """Serves an allowed file with HTTP Range support (phone video players require it)."""
        if not _media_allowed(path):
            return self._send(404, {"error": "not an allowed media file"})
        size = os.path.getsize(path)
        ctype = mimetypes.guess_type(path)[0] or "application/octet-stream"
        start, end = 0, size - 1
        m = re.match(r"bytes=(\d*)-(\d*)", self.headers.get("Range", ""))
        code = 200
        if m and (m.group(1) or m.group(2)):
            if m.group(1):
                start = int(m.group(1))
                end = int(m.group(2)) if m.group(2) else size - 1
            else:
                start = max(0, size - int(m.group(2)))
            end = min(end, size - 1)
            if start > end:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{size}")
                self.end_headers()
                return
            code = 206
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(end - start + 1))
        if code == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if self.command == "HEAD":
            return
        with open(path, "rb") as f:
            f.seek(start)
            left = end - start + 1
            try:
                while left > 0:
                    chunk = f.read(min(1 << 20, left))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    left -= len(chunk)
            except (BrokenPipeError, ConnectionResetError):
                pass  # the player seeks by dropping connections; that is normal


def main():
    os.makedirs(STATIC, exist_ok=True)
    init_db()
    tok = token()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=lock_watcher, daemon=True).start()
    builds.init_db(log_event)   # jobs and the quota probe run in host.py
    threading.Thread(target=perf_import_loop, daemon=True).start()
    srv.daemon_threads = True
    print(f"Agent Harness on http://localhost:{PORT}/  (phone: http://<this-pc-ip>:{PORT}/?t={tok})")
    srv.serve_forever()


if __name__ == "__main__":
    main()
