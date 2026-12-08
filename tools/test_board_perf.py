"""Checks for the Board (tickets) and the DawnTown perf tracker (owner 12-05).

  python tools/test_board_perf.py              # the working tree
  python tools/test_board_perf.py --rev main   # the code before the feature (must FAIL)

Copies the server's files (from the working tree or `git show REV:`) into a throwaway folder in this worktree and
starts THAT server.py on a free port against an OLD-schema harness.db in the folder (pre-project tables, a
half-made tickets table): nothing live is read or written. A fake agent host serves a fixed agent list (no live
agent is listed or messaged) and PATH holds no `claude`, so no terminal agent leaks in. The folder is deleted
at the end. Covers: the migrations, /api/board + `harness.py board`, /api/perf + `harness.py perf`, the
Release-only rejection, the file-fallback import and token auth for a non-local client.
"""
import argparse
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILES = ("server.py", "config.py", "builds.py", "agents_view.py", "quota.py", "scratch.py", "board.py", "perf.py",
         "harness.py", "static/index.html", "static/agent.html")
AGENTS = [{"name": "Reviewer", "enabled": True, "project": "PXLForge", "color": "#ff6826"},
          {"name": "Builder", "enabled": True, "project": "PXLForge", "color": "#5aa2ff"},
          {"name": "Artist", "enabled": False, "project": "PXLForge"},
          {"name": "OtherLead", "enabled": True, "project": "Other"}]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def stage(rev):
    tmp = os.path.join(ROOT, f"_boardperf_test_{os.getpid()}")
    os.makedirs(os.path.join(tmp, "static"))
    for f in FILES:
        dst = os.path.join(tmp, f)
        if rev:
            r = subprocess.run(["git", "-C", ROOT, "show", f"{rev}:{f}"], capture_output=True)
            if r.returncode:
                continue   # board.py / perf.py do not exist before the change
            open(dst, "wb").write(r.stdout)
        elif os.path.exists(os.path.join(ROOT, f)):
            shutil.copy(os.path.join(ROOT, f), dst)
    host_port, port = free_port(), free_port()
    json.dump({"agentHostPort": host_port, "port": port, "lockDir": os.path.join(tmp, "locks"), "repo": "",
               "perfImportDirs": [os.path.join(tmp, "DawnProject")], "perfImportSeconds": 1},
              open(os.path.join(tmp, "harness.config.json"), "w"))
    open(os.path.join(tmp, "harness.token"), "w").write("test-token-123")
    # an OLD database: the pre-projects tables (no `project` column) and a half-made tickets table
    c = sqlite3.connect(os.path.join(tmp, "harness.db"))
    c.executescript("""
        CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, agent TEXT NOT NULL, kind TEXT NOT NULL, title TEXT NOT NULL,
            body TEXT DEFAULT '', options TEXT DEFAULT '[]', media TEXT DEFAULT '[]', recommend TEXT DEFAULT '',
            priority INTEGER DEFAULT 1, status TEXT DEFAULT 'open', answer TEXT DEFAULT '', note TEXT DEFAULT '',
            created REAL, answered REAL, delivered REAL);
        CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, t REAL, agent TEXT, kind TEXT, text TEXT, status TEXT DEFAULT '');
        CREATE TABLE agents(name TEXT PRIMARY KEY, state TEXT DEFAULT '', task TEXT DEFAULT '', detail TEXT DEFAULT '', updated REAL);
        CREATE TABLE tickets(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, notes TEXT DEFAULT '');
        INSERT INTO tickets(title, notes) VALUES('legacy ticket', 'from before the migration');
        INSERT INTO events(t, agent, kind, text) VALUES(1, 'Reviewer', 'note', 'old event');
    """)
    c.commit()
    c.close()
    return tmp, host_port, port


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rev", default="")
    ap.add_argument("--child", nargs=3, default=None, help=argparse.SUPPRESS)
    a = ap.parse_args()
    if a.child:
        return child(a.child[0], int(a.child[1]), int(a.child[2]), a.rev)
    tmp, host_port, port = stage(a.rev)
    try:   # the checks run in a child process, so every handle is gone before the folder is deleted
        rc = subprocess.run([sys.executable, os.path.abspath(__file__), "--child", tmp, str(host_port), str(port),
                             "--rev", a.rev]).returncode
    finally:
        time.sleep(0.5)
        shutil.rmtree(tmp, ignore_errors=True)
    print("staging folder removed" if not os.path.exists(tmp) else f"WARNING: {tmp} left behind")
    sys.exit(rc)


class FakeAgentHost(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        body = json.dumps(AGENTS if self.path.startswith("/agents") else {"error": "no"}).encode()
        self.send_response(200 if self.path.startswith("/agents") else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):   # nothing may message an agent
        FakeAgentHost.posts.append(self.path)
        self.send_response(500)
        self.end_headers()


FakeAgentHost.posts = []


def child(tmp, host_port, port, rev):
    results = []

    def check(name, ok, got=""):
        results.append(bool(ok))
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f": {got}" if not ok else ""), flush=True)

    base = f"http://127.0.0.1:{port}"

    def api(path, body=None, host=None):
        req = urllib.request.Request((host or base) + path, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"}, method="GET" if body is None else "POST")
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw[:1] in (b"{", b"[") else raw.decode(errors="replace"))
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, raw.decode(errors="replace")

    env = dict(os.environ, HARNESS_PORT=str(port), HARNESS_PROJECT="PXLForge", HARNESS_DEFAULT_PROJECT="PXLForge", HARNESS_AGENT="Builder",
               PATH=os.path.dirname(sys.executable) + os.pathsep + os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32"))
    env.pop("HARNESS_DB", None)

    def cli(*args):
        r = subprocess.run([sys.executable, os.path.join(tmp, "harness.py"), *args], capture_output=True, text=True,
                           env=env, timeout=60)
        try:
            return r.returncode, json.loads(r.stdout)
        except ValueError:
            return r.returncode, r.stdout + r.stderr

    hs = ThreadingHTTPServer(("127.0.0.1", host_port), FakeAgentHost)
    threading.Thread(target=hs.serve_forever, daemon=True).start()
    srv = subprocess.Popen([sys.executable, os.path.join(tmp, "server.py")], cwd=tmp, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        for _ in range(100):
            try:
                urllib.request.urlopen(base + "/api/projects", timeout=2)
                break
            except Exception:
                time.sleep(0.2)
        else:
            check("server started", False, srv.stdout.read(4000) if srv.poll() is not None else "no answer")
            raise SystemExit
        db = sqlite3.connect(os.path.join(tmp, "harness.db"), timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("INSERT INTO projects(name, root, lead, created) VALUES('Other', ?, 'OtherLead', 1)", (tmp,))
        db.commit()

        # ------------------------------------------------ migrations
        cols = lambda t: {r[1] for r in db.execute(f"PRAGMA table_info({t})")}
        want_t = {"project", "notes", "priority", "assignee", "section", "position", "link", "created_by", "created",
                  "updated", "delivered"}
        check("migration: tickets gained every column", want_t <= cols("tickets"), sorted(want_t - cols("tickets")))
        check("migration: ticket_events created", {"ticket_id", "t", "who", "action", "detail", "project"} <= cols("ticket_events"),
              sorted(cols("ticket_events")))
        check("migration: perf_runs created", {"zone", "mode", "total_median", "data", "digest", "project"} <= cols("perf_runs"),
              sorted(cols("perf_runs")))
        check("migration: the old project-column migration still runs", "project" in cols("items") and "project" in cols("events"))
        legacy = db.execute("SELECT * FROM tickets WHERE title='legacy ticket'").fetchone()
        check("migration: an existing ticket gets the defaults (PXLForge, ToAssign, Backlog, P2)",
              legacy and (legacy["project"], legacy["assignee"], legacy["section"], legacy["priority"]) == ("PXLForge", "ToAssign", "Backlog", 2),
              dict(legacy) if legacy else None)
        sys.path.insert(0, tmp)
        try:
            import board as board_mod
            import perf as perf_mod
            m = sqlite3.connect(":memory:")
            for _ in range(2):
                board_mod.init_db(m)
                perf_mod.init_db(m)
            check("migration: init_db is idempotent", True)
        except Exception as e:
            check("migration: init_db is idempotent", False, repr(e))
            board_mod = perf_mod = None

        # ------------------------------------------------ board API
        code, b = api("/api/board?project=PXLForge")
        names = [c["name"] for c in b.get("columns", [])] if code == 200 else []
        check("board: columns = To assign, Owner, lead first, then agents by name", names == ["ToAssign", "Owner", "Reviewer", "Artist", "Builder"],
              (code, names))
        art = next((c for c in b.get("columns", []) if c["name"] == "Artist"), {}) if code == 200 else {}
        check("board: a disabled agent is shown, flagged disabled", art.get("enabled") is False, art)
        check("board: the legacy ticket is listed", code == 200 and any(t["title"] == "legacy ticket" for t in b["tickets"]))
        code, t1 = api("/api/board", {"project": "PXLForge", "title": "Fix bank teeth", "agent": "builder", "priority": "p1",
                                      "section": "wip", "notes": "see pinpoint 4", "link": "gate 1117bh", "by": "Reviewer"})
        check("board: create normalises agent/section/priority", code == 200 and (t1.get("agent"), t1.get("section"), t1.get("priority"),
              t1.get("created_by")) == ("Builder", "WIP", 1, "Reviewer"), (code, t1))
        bad = [api("/api/board", {"project": "PXLForge", "title": "x", "agent": "Nobody"})[0],
               api("/api/board", {"project": "PXLForge", "title": ""})[0],
               api("/api/board", {"project": "PXLForge", "title": "x", "priority": "P7"})[0],
               api("/api/board", {"project": "PXLForge", "title": "x", "section": "Done"})[0],
               api("/api/board", {"project": "Nope", "title": "x"})[0]]
        check("board: unknown agent / empty title / bad priority / bad section -> 400, unknown project -> 404",
              bad == [400, 400, 400, 400, 404], bad)
        tid = t1.get("id", 0)
        code, mv = api("/api/board/move", {"id": tid, "section": "Delivered", "by": "Reviewer"})
        check("board: move to Delivered stamps delivered", code == 200 and mv.get("delivered"), (code, mv))
        code, mv = api("/api/board/move", {"id": tid, "agent": "Owner", "section": "Backlog", "by": "Owner"})
        check("board: move out of Delivered clears it, Owner column works", code == 200 and mv.get("delivered") is None
              and mv.get("agent") == "Owner", (code, mv))
        code, ed = api("/api/board/edit", {"id": tid, "title": "Fix the bank teeth", "priority": 3, "notes": "longer notes", "by": "Owner"})
        check("board: edit title/priority/notes", code == 200 and (ed.get("title"), ed.get("priority"), ed.get("notes")) ==
              ("Fix the bank teeth", 3, "longer notes"), (code, ed))
        check("board: edit with an empty title -> 400", api("/api/board/edit", {"id": tid, "title": "  "})[0] == 400)
        code, full = api(f"/api/board/ticket?id={tid}")
        acts = [(e["action"], e["who"]) for e in full.get("events", [])] if code == 200 else []
        check("board: every change is in ticket_events with who", acts == [("create", "Reviewer"), ("move", "Reviewer"),
              ("move", "Owner"), ("edit", "Owner")], acts)
        mv_ev = next((e for e in full.get("events", []) if e["action"] == "move"), {}) if code == 200 else {}
        check("board: a move event records from and to", mv_ev.get("detail") == {"from": {"agent": "Builder", "section": "WIP"},
              "to": {"agent": "Builder", "section": "Delivered"}}, mv_ev.get("detail"))
        ids = [api("/api/board", {"project": "PXLForge", "title": n, "agent": "Builder"})[1].get("id") for n in "ABC"]
        api("/api/board/move", {"id": ids[2], "agent": "Builder", "section": "Backlog", "index": 0})
        code, b = api("/api/board?project=PXLForge&agent=Builder&section=Backlog")
        order = [t["title"] for t in b.get("tickets", [])] if code == 200 else []
        check("board: index places a card (C dragged to the top) + agent/section filter", order == ["C", "A", "B"], order)
        code, other = api("/api/board", {"project": "Other", "title": "other project's ticket", "agent": "OtherLead"})
        code2, b = api("/api/board?project=PXLForge")
        check("board: project scoping (Other's ticket not on PXLForge, Builder not valid in Other)",
              code == 200 and all(t["title"] != "other project's ticket" for t in b.get("tickets", []))
              and api("/api/board", {"project": "Other", "title": "x", "agent": "Builder"})[0] == 400, (code, other))
        db.execute("INSERT INTO tickets(title, project, assignee, section, created, updated) VALUES('orphan', 'PXLForge', 'Ghost', 'WIP', 1, 1)")
        db.commit()
        code, b = api("/api/board?project=PXLForge")
        ghost = next((c for c in b.get("columns", []) if c["name"] == "Ghost"), None) if code == 200 else None
        check("board: a removed agent's tickets keep a (dimmed) column", ghost and ghost.get("gone") and not ghost.get("enabled"), ghost)
        code, d = api("/api/board/delete", {"id": ids[0], "by": "Owner"})
        gone = api(f"/api/board/ticket?id={ids[0]}")[0]
        logged = db.execute("SELECT action FROM ticket_events WHERE ticket_id=? ORDER BY id DESC", (ids[0],)).fetchone()
        check("board: delete removes the ticket, the log keeps a delete event", code == 200 and gone == 404
              and logged and logged[0] == "delete", (code, gone, logged and logged[0]))
        check("board: move/edit/delete of a missing ticket -> 404",
              [api(p, {"id": 999999})[0] for p in ("/api/board/move", "/api/board/edit", "/api/board/delete")] == [404, 404, 404])

        # ------------------------------------------------ board CLI
        rc, out = cli("board", "add", "--title", "CLI ticket", "--priority", "P1", "--agent", "Reviewer", "--link", "abc123")
        check("cli: board add (created_by from HARNESS_AGENT)", rc == 0 and out.get("agent") == "Reviewer" and out.get("priority") == "P1",
              (rc, out))
        cid = out.get("id") if isinstance(out, dict) else 0
        rc, out = cli("board", "move", str(cid), "--section", "WIP")
        check("cli: board move", rc == 0 and out.get("section") == "WIP", (rc, out))
        rc, out = cli("board", "edit", str(cid), "--notes", "from the CLI", "--priority", "3")
        check("cli: board edit", rc == 0 and out.get("priority") == "P3", (rc, out))
        rc, out = cli("board", "list", "--agent", "Reviewer", "--section", "WIP")
        check("cli: board list --agent --section", rc == 0 and [t["title"] for t in out] == ["CLI ticket"], (rc, out))
        rc, out = cli("board", "show", str(cid))
        check("cli: board show (notes + history, created by Builder)", rc == 0 and out.get("notes") == "from the CLI"
              and out.get("created_by") == "Builder" and [e["action"] for e in out.get("events", [])] == ["create", "move", "edit"], (rc, out))
        rc, out = cli("board", "move", str(cid))
        check("cli: board move with nothing to do refuses (exit 2)", rc == 2, (rc, out))
        rc, out = cli("board", "add", "--title", "x", "--agent", "Nobody")
        check("cli: board add to an unknown agent fails (exit 1, the server's 400)", rc == 1 and "400" in json.dumps(out), (rc, out))

        # ------------------------------------------------ perf API
        run = {"zone": "Saloon bar", "mode": "editor", "scene": "/Project/Maps/DawnTown.pxlscene", "frames": 240, "warmup": 12,
               "resolution": [1892, 854], "preset": "Epic", "giMode": "baked", "commit": "987b12c80", "config": "Release",
               "time": "2026-12-05T04:10:00", "total": {"median": 12.8, "p10": 12.7, "p90": 13.6, "mean": 12.9},
               "cpu": {"median": 7.1, "p10": 7.0, "p90": 7.5, "mean": 7.2}, "gpu": {"median": 12.6, "p10": 12.5, "p90": 13.4, "mean": 12.7},
               "cpuZones": {"Batch": {"median": 2.1, "p10": 2.0, "p90": 2.3}, "Script": {"median": 0.4, "p10": 0.3, "p90": 0.5}},
               "gpuZones": {"Scene": {"median": 6.2, "p10": 6.1, "p90": 6.4}, "DDGI": {"median": 1.9, "p10": 1.8, "p90": 2.0}}}
        code, r1 = api("/api/perf/runs?project=PXLForge", run)
        check("perf: POST a Release run", code == 200 and r1.get("id") and r1.get("duplicate") is False, (code, r1))
        code, r2 = api("/api/perf/runs", run)
        check("perf: the same run again is one run (duplicate)", code == 200 and r2.get("id") == r1.get("id") and r2.get("duplicate"), (code, r2))
        rej = {k: api("/api/perf/runs", dict(run, **v))[0] for k, v in
               {"Debug": {"config": "Debug"}, "release (case)": {"config": "release"}, "no config": {"config": None},
                "bad mode": {"mode": "game"}, "no zone": {"zone": " "}, "no total": {"total": None},
                "bad median": {"total": {"median": "fast"}}, "bad resolution": {"resolution": [1892]}}.items()}
        check("perf: non-Release (and malformed) runs -> 400", set(rej.values()) == {400}, rej)
        code, body = api("/api/perf/runs", dict(run, config="Debug"))
        check("perf: the 400 says Release only", "Release" in json.dumps(body), body)
        check("perf: unknown project -> 400", api("/api/perf/runs?project=Nope", dict(run, zone="z"))[0] == 400)
        api("/api/perf/runs", dict(run, time="2026-12-05T09:00:00", commit="aaaa111", total=dict(run["total"], median=8.1)))
        api("/api/perf/runs", dict(run, zone="Main street", total=dict(run["total"], median=10.2)))
        api("/api/perf/runs", dict(run, zone="Train yard", mode="pie", total=dict(run["total"], median=15.0)))
        code, z = api("/api/perf/zones?project=PXLForge")
        check("perf: GET zones (contract shape)", code == 200 and z == {"zones": ["Main street", "Saloon bar", "Train yard"]}, (code, z))
        code, s = api("/api/perf?project=PXLForge&mode=editor")
        rows = [(x["zone"], x["latest"]["total"], x["runs"]) for x in s.get("zones", [])] if code == 200 else []
        check("perf: summary = latest run per zone, worst first, PIE runs excluded",
              rows == [("Main street", 10.2, 1), ("Saloon bar", 8.1, 2)] and s.get("targetMs") == 8.33, (code, rows))
        pts = {x["zone"]: x.get("points") for x in s.get("zones", [])} if code == 200 else {}
        sal = pts.get("Saloon bar") or []
        check("perf: summary points = every run [t, total] oldest first (progression graph)",
              [p[1] for p in sal] == [12.8, 8.1] and all(len(p) == 2 and p[0] for p in sal) and sal[0][0] <= sal[1][0]
              and [p[1] for p in pts.get("Main street") or []] == [10.2], pts)
        code, d = api("/api/perf/zone?project=PXLForge&mode=editor&zone=Saloon%20bar")
        check("perf: zone detail = latest run's zone maps + history newest first",
              code == 200 and d["latest"]["commit"] == "aaaa111" and set(d["latest"]["gpuZones"]) == {"Scene", "DDGI"}
              and [h["total"] for h in d["history"]] == [8.1, 12.8], (code, d if code != 200 else d["history"]))
        check("perf: GET mode=game -> 400, unknown zone -> 404",
              (api("/api/perf?project=PXLForge&mode=game")[0], api("/api/perf/zone?project=PXLForge&mode=pie&zone=nope")[0]) == (400, 404))

        # ------------------------------------------------ perf progression graph: the page's session grouping (node)
        page = open(os.path.join(tmp, "static", "index.html"), encoding="utf-8").read()
        a, b = page.find("// <perfSessions>"), page.find("// </perfSessions>")
        node = shutil.which("node")
        if a < 0 or b < 0:
            check("perf graph: index.html defines perfSessions", False)
        elif not node:
            print("SKIP  perf graph: session grouping (no node on PATH)", flush=True)
        else:
            h = 3600
            zones = [{"zone": "A", "points": [[0, 10.0], [600, 9.0], [5 * h, 8.0]]},           # A twice in session 1: last counts
                     {"zone": "B", "points": [[300, 14.0], [5 * h + 60, 12.0], [7 * h + 61, 11.0]]},
                     {"zone": "C", "points": [[900, 20.0], [5 * h + 120, None]]}]              # a null total is skipped
            js = page[a:b] + f"\nprocess.stdout.write(JSON.stringify(perfSessions({json.dumps(zones)})));"
            r = subprocess.run([node, "-e", js], capture_output=True, text=True, timeout=30)
            try:
                got = [(s["t0"], s["runs"], s["zones"], s["median"], s["worst"], s["worstZone"]) for s in json.loads(r.stdout)]
            except (ValueError, KeyError, TypeError):
                got = r.stdout + r.stderr
            check("perf graph: runs < 2 h apart are one session (zone's last run, median + worst across zones)",
                  got == [(0, 4, 3, 14.0, 20.0, "C"), (5 * h, 2, 2, 10.0, 12.0, "B"), (7 * h + 61, 1, 1, 11.0, 11.0, "B")], got)

        # ------------------------------------------------ perf file fallback
        pend = os.path.join(tmp, "DawnProject", "Saved", "PerfCapture", "pending")
        os.makedirs(pend)
        good, debug = os.path.join(pend, "run-good.json"), os.path.join(pend, "run-debug.json")
        json.dump(dict(run, zone="Bank vault", time="2026-12-05T05:00:00"), open(good, "w"))
        json.dump(dict(run, zone="Debug zone", config="Debug"), open(debug, "w"))
        old = time.time() - 30
        os.utime(good, (old, old))
        os.utime(debug, (old, old))
        t0 = time.time()
        while (os.path.exists(good) or os.path.exists(debug)) and time.time() - t0 < 15:
            time.sleep(0.3)
        imported = os.path.join(pend, "..", "imported", "run-good.json")
        rejected = os.path.join(pend, "..", "rejected", "run-debug.json")
        check("perf file: a pending run is imported and moved to imported/", os.path.exists(imported) and not os.path.exists(good))
        check("perf file: a Debug run is moved to rejected/ with a .err note",
              os.path.exists(rejected) and "Release" in open(rejected + ".err").read())
        code, z = api("/api/perf/zones?project=PXLForge")
        check("perf file: the imported zone is listed, the rejected one not",
              code == 200 and "Bank vault" in z["zones"] and "Debug zone" not in z["zones"], z)
        src = db.execute("SELECT source FROM perf_runs WHERE zone='Bank vault'").fetchone()
        check("perf file: source names the file", src and src[0] == "file:run-good.json", src and src[0])
        if perf_mod:
            young = os.path.join(pend, "young.json")
            json.dump(dict(run, zone="Young"), open(young, "w"))
            got = []
            n = perf_mod.import_pending(lambda p, b, s: got.append(b) or (1, False), dirs=[(pend, "PXLForge")],
                                        now=os.path.getmtime(young) + 1)
            check("perf file: a file younger than 2 s waits (may still be being written)", n == 0 and not got and os.path.exists(young))
            open(young, "w").write('{"zone": "half writ')
            n = perf_mod.import_pending(lambda p, b, s: (1, False), dirs=[(pend, "PXLForge")], now=os.path.getmtime(young) + 10)
            check("perf file: unreadable JSON is retried while fresh, not rejected", n == 0 and os.path.exists(young))
            os.remove(young)
        else:
            check("perf file: import_pending exists", False)

        # ------------------------------------------------ perf CLI
        rc, out = cli("perf", "list", "--mode", "editor")
        check("cli: perf list", rc == 0 and [x["zone"] for x in out.get("zones", [])][:1] == ["Bank vault"]
              and out["zones"][0]["fps"] == round(1000 / 12.8, 1), (rc, out))
        rc, out = cli("perf", "show", "Saloon bar")
        check("cli: perf show (both modes)", rc == 0 and out.get("editor") and out.get("pie") is None
              and len(out["editor"]["history"]) == 2, (rc, out if rc else list(out)))

        # ------------------------------------------------ auth: a non-local client needs the token
        lan = None
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("10.255.255.255", 1))
            lan = s.getsockname()[0]
            s.close()
        except OSError:
            pass
        if lan and not lan.startswith("127."):
            h = f"http://{lan}:{port}"
            codes = (api("/api/perf/runs", dict(run, zone="Remote"), host=h)[0],
                     api("/api/board", {"project": "PXLForge", "title": "remote"}, host=h)[0],
                     api("/api/perf/zones", host=h)[0],
                     api("/api/perf/runs?t=test-token-123", dict(run, zone="Remote"), host=h)[0])
            check(f"auth: from {lan} without the token -> 401 (perf POST, board POST, GET); with it -> 200", codes == (401, 401, 401, 200), codes)
        else:
            print("SKIP  auth: no LAN address to test a non-local client from")

        # ------------------------------------------------ the page and the old endpoints still work
        code, st = api("/api/state?project=PXLForge")
        check("state: /api/state still answers", code == 200 and isinstance(st, dict) and st.get("project", {}).get("name") == "PXLForge", code)
        code, page = api("/")
        check("page: Board and Perf tabs next to Answered", code == 200 and 'data-v="tickets">Board<' in page and 'data-v="perf">Perf<' in page)
        check("board notifies only via generic /send pings (owner 12-05)", all(x.endswith("/send") for x in FakeAgentHost.posts), FakeAgentHost.posts)
        db.close()
    except SystemExit:
        pass
    except Exception as e:
        import traceback
        traceback.print_exc()
        check("no exception", False, repr(e))
    finally:
        srv.terminate()
        try:
            srv.wait(10)
        except subprocess.TimeoutExpired:
            srv.kill()
        hs.shutdown()
    print(f"{sum(results)}/{len(results)} passed{' (rev ' + rev + ')' if rev else ''}", flush=True)
    return 0 if results and all(results) else 1


if __name__ == "__main__":
    r = main()
    if isinstance(r, int):
        sys.exit(r)
