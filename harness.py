"""Agent side of the Agent Harness. Talks to the local server (http://127.0.0.1:8765).

  python harness.py ask --agent Artist --title "Ship walk_cycle_v3?" \
         --kind review --media C:/path/a.mp4 C:/path/b.mp4 --body "..." --recommend Pass
  python harness.py ask --agent Designer --title "Shop location?" --kind choice \
         --options "East" "West" --recommend "East"
  python harness.py answers --agent Artist          # collect answered items (marks them delivered)
  python harness.py status --agent Artist --state working --task "rig export" --detail "18 clips"
  python harness.py event --agent Reviewer --kind gate --status ok --text "branch landed e047d13f"
  python harness.py withdraw --id 12
  python harness.py build --agent Builder --tree C:/src/myproject --config Debug Release --wait
  python harness.py build-status --id 7      # queue position, step, exit code, log tail
  python harness.py builds                   # the queue
  python harness.py build-cancel --id 7
  python harness.py run --agent Renderer --cwd C:/src/myproject --gpu --note "capture" \
         --cmd "python tests/run_captures.py" --wait   # captures/exe runs, FIFO gpu.lock
  python harness.py scratch [--agent X] [--rescan] [--json]   # disk scratch usage vs quota, per path + unowned

SCRATCH QUOTA: your worktrees' build*/ dirs (trees you ran jobs from in 14 days) and your registered scratch
folders (harness-scratch.json, kept by the Reviewer) count against a per-agent quota. Over it, your HEAVY jobs
are held ('scratch quota: ...'); delete what you no longer need, then `scratch --rescan --agent <you>`.

Projects: ask/status/event/build/run take --project (default: env HARNESS_PROJECT, which the agent host
sets for every hosted agent, else PXLForge). `builds` lists every project's jobs (the one-heavy-job rules
are machine-wide) unless --project is given. Builds and --gpu jobs are PXLForge-only.
A project's agents manage their own team (refused for any other project's agents; the caller is
--agent, default env HARNESS_AGENT):
  python harness.py team                                     # this project's agents
  python harness.py team-new --name Worker1 --prompt "first task" [--cwd <dir inside the project>]   (lead only)
  python harness.py team-send --name Worker1 --text "..."
  python harness.py team-enable --name Worker1 / team-disable --name Worker1                       (lead only)

BOARD (12-05): tickets per agent column (plus Owner and ToAssign), sections WIP | Backlog | Delivered.
Delivered = landed on main (move it after the fact). Your changes are logged as you (--by, default env HARNESS_AGENT).
  python harness.py board list [--agent X] [--section WIP]
  python harness.py board add --title "..." [--notes "..."] [--priority P2] [--agent X|Owner|ToAssign] [--section Backlog] [--link <gate/sha/event>]
  python harness.py board move 12 [--agent X] [--section WIP|Backlog|Delivered]
  python harness.py board edit 12 [--title ...] [--notes ...] [--priority P1] [--link ...]
  python harness.py board show 12                            # notes, dates, history
PERF (12-05): DawnTown perf runs posted by the engine's F9 capture (Release only).
  python harness.py perf list [--mode editor|pie]            # one row per zone: latest median total, cpu, gpu
  python harness.py perf show "Saloon bar" [--mode pie]      # latest run's per-pass zones + the zone's history

BUILDS RUN IN THE HARNESS, not in your shell: if your wait is killed, the build keeps going.
Re-attach with build-status (or build ... --wait on a new submit only if it really failed).

kind: yesno (Yes/No), choice (--options required), review (Pass/Fail unless --options), info (Seen).
Every command prints JSON. Exit code 1 if the server is not running.
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:" + os.environ.get("HARNESS_PORT", "8765")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import config  # noqa: E402

PROJECT = os.environ.get("HARNESS_PROJECT") or config.DEFAULT_PROJECT


def _current_row(agent, project=PROJECT):
    try:
        for a in call("/api/state?project=" + urllib.request.quote(project)).get("agents", []):
            if a.get("name") == agent:
                return a
    except Exception:
        pass
    return {}


def call(path, payload=None):
    req = urllib.request.Request(BASE + path, data=None if payload is None else json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"},
                                 method="GET" if payload is None else "POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        print(json.dumps({"error": e.code, "body": e.read().decode(errors="replace")}))
        sys.exit(1)
    except urllib.error.URLError as e:
        print(json.dumps({"error": f"harness server not running ({e.reason})"}))
        sys.exit(1)


def wait_build(jid):
    """Polls until the build finishes. Safe to lose: the build itself runs in the harness."""
    import time
    last = None
    while True:
        j = call(f"/api/build?id={jid}")
        state = (j["status"], j.get("step"), j.get("position"))
        if state != last:
            print(f"job #{jid}: {j['status']} step={j.get('step') or '-'} queue={j.get('position') or '-'}", flush=True)
            last = state
        if j["status"] in ("ok", "fail", "cancelled"):
            return {k: j[k] for k in ("id", "status", "exit_code", "log")} | {"logTail": j["logTail"][-2500:]}
        time.sleep(10)


def print_scratch(snap):
    import time
    fmt = lambda t: time.strftime("%Y-%m-%d %H:%M", time.localtime(t)) if t else "never"
    print(f"measured {fmt(snap.get('measuredAt'))}" + (f" (pass {snap['durationS']} s)" if snap.get("durationS") else "")
          + (" -- a pass is running now" if snap.get("scanning") else "") + f"   D: free {snap.get('diskFreeGB')} GB")
    if snap.get("warning") or snap.get("error"):
        print("WARNING:", snap.get("warning") or snap.get("error"))
    for r in snap.get("agents", []):
        flag = "EXEMPT" if r["exempt"] else ("OVER QUOTA: heavy jobs held" if r["over"] else "ok")
        q = "unlimited" if r["quotaGB"] <= 0 else f"{r['quotaGB']:g} GB"
        print(f"{r['agent']:<18} {r['usedGB']:8.1f} GB / {q:<9} {flag}")
        for p in r["paths"]:
            print(f"    {p['GB']:8.2f} GB  {p['path']}  [{p['kind']}{', missing' if p.get('missing') else ''}]"
                  + (f"  newest {fmt(p['newest'])}" if p.get("newest") else ""))
    un = snap.get("unowned") or []
    print("UNOWNED folders under the scratch root (charged to nobody; the Reviewer registers or deletes them):" if un
          else "no unowned scratch folders over the threshold")
    for u in un:
        print(f"    {u['GB']:8.2f} GB  {u['path']}  newest file {fmt(u.get('newest'))}" + (f"  ({u['note']})" if u.get("note") else ""))


def _q(**kw):
    return "?" + "&".join(f"{k}={urllib.request.quote(str(v))}" for k, v in kw.items() if v)


def _day(t):
    import time
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(t)) if t else None


def board_cmd(args):
    act = args.board_action
    face = lambda t: {"id": t["id"], "title": t["title"], "priority": t["p"], "agent": t["agent"], "section": t["section"],
                      "link": t["link"], "updated": _day(t["updated"])}
    if act == "list":
        b = call("/api/board" + _q(project=args.project, agent=args.agent, section=args.section))
        return [face(t) for t in b["tickets"]]
    if act == "show":
        t = call(f"/api/board/ticket?id={args.id}")
        for k in ("created", "updated", "delivered"):
            t[k] = _day(t[k])
        for e in t.get("events", []):
            e["t"] = _day(e["t"])
        return t
    if act == "add":
        return face(call("/api/board", {"project": args.project, "by": args.by, "title": args.title, "notes": args.notes,
                                        "priority": args.priority, "agent": args.agent, "section": args.section,
                                        "link": args.link}))
    if act == "move":
        if not args.agent and not args.section:
            print(json.dumps({"error": "move: give --agent and/or --section"}))
            sys.exit(2)
        return face(call("/api/board/move", {"id": args.id, "by": args.by, "agent": args.agent, "section": args.section}))
    body = {"id": args.id, "by": args.by}
    body.update({k: getattr(args, k) for k in ("title", "notes", "priority", "link") if getattr(args, k) is not None})
    return face(call("/api/board/edit", body))


def perf_cmd(args):
    if args.perf_action == "list":
        s = call("/api/perf" + _q(project=args.project, mode=args.mode))
        return {"mode": s["mode"], "targetMs": s["targetMs"], "zones": [
            {"zone": z["zone"], "totalMs": z["latest"]["total"],
             "fps": round(1000 / z["latest"]["total"], 1) if z["latest"]["total"] else None,
             "cpuMs": z["latest"]["cpu"], "gpuMs": z["latest"]["gpu"], "time": z["latest"]["time"],
             "commit": z["latest"]["commit"], "runs": z["runs"]} for z in s["zones"]]}
    return call("/api/perf/zone" + _q(project=args.project, zone=args.zone, mode=args.mode))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="action", required=True)
    pp = argparse.ArgumentParser(add_help=False)
    pp.add_argument("--project", default=PROJECT, help="default: env HARNESS_PROJECT, else the config defaultProject")
    me = argparse.ArgumentParser(add_help=False)
    me.add_argument("--agent", default=os.environ.get("HARNESS_AGENT", ""), help="you (default: env HARNESS_AGENT)")
    a = sub.add_parser("ask", parents=[pp])
    a.add_argument("--agent", required=True)
    a.add_argument("--title", required=True)
    a.add_argument("--kind", default="yesno", choices=["yesno", "choice", "review", "info"])
    a.add_argument("--body", default="")
    a.add_argument("--options", nargs="*", default=None)
    a.add_argument("--media", nargs="*", default=[])
    a.add_argument("--recommend", default="")
    a.add_argument("--priority", type=int, default=1, choices=[0, 1, 2])
    n = sub.add_parser("answers")
    n.add_argument("--agent", required=True)
    n.add_argument("--peek", action="store_true", help="don't mark as delivered")
    s = sub.add_parser("status", parents=[pp])
    s.add_argument("--agent", required=True)
    s.add_argument("--state", default="working", choices=["working", "blocked", "waiting", "idle"])
    s.add_argument("--task", default="")
    s.add_argument("--detail", default="")
    e = sub.add_parser("event", parents=[pp])
    e.add_argument("--agent", required=True)
    e.add_argument("--text", required=True)
    e.add_argument("--kind", default="note", choices=["gate", "done", "blocked", "lock", "build", "note", "loop", "answer"])
    e.add_argument("--status", default="", choices=["", "ok", "fail", "run", "wait"])
    bd = sub.add_parser("build", parents=[pp])
    bd.add_argument("--agent", required=True)
    bd.add_argument("--tree", required=True, help="worktree root holding CMakeLists.txt and build/")
    bd.add_argument("--config", nargs="+", default=["Debug"], choices=["Debug", "Release"])
    bd.add_argument("--target", default="")
    bd.add_argument("--configure", action="store_true", help="run cmake -S . -B build first")
    bd.add_argument("--note", default="")
    bd.add_argument("--build-dir", default="", help="default: the dir holding CMakeCache.txt (build-<suffix> or build)")
    bd.add_argument("--wait", action="store_true", help="block until done; prints the log tail")
    rn = sub.add_parser("run", parents=[pp])
    rn.add_argument("--agent", required=True)
    rn.add_argument("--cwd", required=True)
    rn.add_argument("--cmd", required=True, help="bash command line")
    rn.add_argument("--gpu", action="store_true", help="wait in the FIFO gpu.lock queue first")
    rn.add_argument("--note", default="")
    rn.add_argument("--wait", action="store_true")
    bs = sub.add_parser("build-status")
    bs.add_argument("--id", type=int, required=True)
    bs.add_argument("--wait", action="store_true")
    sub.add_parser("builds").add_argument("--project", default="", help="only this project's jobs")
    sub.add_parser("team", parents=[me])
    tn = sub.add_parser("team-new", parents=[me])
    tn.add_argument("--name", required=True)
    tn.add_argument("--prompt", default="", help="its first message")
    tn.add_argument("--cwd", default="", help="a folder inside the project (default: the project root)")
    tn.add_argument("--color", default="")
    ts = sub.add_parser("team-send", parents=[me])
    ts.add_argument("--name", required=True)
    ts.add_argument("--text", required=True)
    for act in ("team-enable", "team-disable"):
        sub.add_parser(act, parents=[me]).add_argument("--name", required=True)
    sc = sub.add_parser("scratch")
    sc.add_argument("--agent", default="", help="only this agent (default: everyone)")
    sc.add_argument("--rescan", action="store_true", help="ask the job host to re-measure now (--agent: only its paths)")
    sc.add_argument("--json", action="store_true")
    bc = sub.add_parser("build-cancel")
    bc.add_argument("--id", type=int, required=True)
    w = sub.add_parser("withdraw")
    w.add_argument("--id", type=int, required=True)
    g = sub.add_parser("get")
    g.add_argument("--id", type=int, required=True)
    by = argparse.ArgumentParser(add_help=False)
    by.add_argument("--by", default=os.environ.get("HARNESS_AGENT", "") or "cli", help="who (default: env HARNESS_AGENT)")
    bo = sub.add_parser("board").add_subparsers(dest="board_action", required=True)
    bl = bo.add_parser("list", parents=[pp])
    bl.add_argument("--agent", default="", help="a column: an agent, Owner or ToAssign")
    bl.add_argument("--section", default="", help="WIP | Backlog | Delivered")
    ba = bo.add_parser("add", parents=[pp, by])
    ba.add_argument("--title", required=True)
    ba.add_argument("--notes", default="")
    ba.add_argument("--priority", default="P2", help="P1 | P2 | P3")
    ba.add_argument("--agent", default="ToAssign", help="assignee: an agent, Owner or ToAssign (default)")
    ba.add_argument("--section", default="Backlog")
    ba.add_argument("--link", default="", help="gate name / sha / board event id")
    bm = bo.add_parser("move", parents=[pp, by])
    bm.add_argument("id", type=int)
    bm.add_argument("--agent", default="")
    bm.add_argument("--section", default="")
    be = bo.add_parser("edit", parents=[pp, by])
    be.add_argument("id", type=int)
    for k in ("--title", "--notes", "--priority", "--link"):
        be.add_argument(k, default=None)
    bo.add_parser("show").add_argument("id", type=int)
    pf = sub.add_parser("perf").add_subparsers(dest="perf_action", required=True)
    pf.add_parser("list", parents=[pp]).add_argument("--mode", default="editor", choices=["editor", "pie"])
    ps = pf.add_parser("show", parents=[pp])
    ps.add_argument("zone")
    ps.add_argument("--mode", default="", choices=["", "editor", "pie"], help="default: both")
    args = ap.parse_args()

    if args.action == "ask":
        out = call("/api/ask", {"agent": args.agent, "title": args.title, "kind": args.kind, "body": args.body,
                                "options": args.options, "media": [m.replace("/", "\\") for m in args.media],
                                "recommend": args.recommend, "priority": args.priority, "project": args.project})
    elif args.action == "answers":
        out = call(f"/api/answers?agent={urllib.request.quote(args.agent)}&mark={0 if args.peek else 1}")
        out = [{k: i[k] for k in ("id", "title", "answer", "note")} for i in out]
    elif args.action == "status":
        cur = _current_row(args.agent, args.project)  # an omitted field keeps its value instead of being blanked
        out = call("/api/status", {"agent": args.agent, "state": args.state or cur.get("state", ""),
                                   "task": args.task if args.task is not None else cur.get("task", ""),
                                   "detail": args.detail if args.detail is not None else cur.get("detail", ""),
                                   "project": args.project})
    elif args.action == "event":
        out = call("/api/event", {"agent": args.agent, "text": args.text, "kind": args.kind, "status": args.status,
                                  "project": args.project})
        # Keep the board row current: agents post events far more often than they post status (2026-10-04).
        try:
            cur = _current_row(args.agent, args.project)
            state = {"blocked": "blocked", "done": "idle", "gate": "waiting"}.get(args.kind) or cur.get("state") or "working"
            call("/api/status", {"agent": args.agent, "state": state, "task": cur.get("task", ""),
                                 "detail": f"{args.kind}: {args.text}"[:240], "project": args.project})
        except Exception:
            pass
    elif args.action == "build":
        out = call("/api/build", {"agent": args.agent, "tree": args.tree, "configs": args.config,
                                  "target": args.target, "configure": args.configure, "note": args.note,
                                  "buildDir": args.build_dir, "project": args.project})
        if args.wait:
            out = wait_build(out["id"])
    elif args.action == "run":
        out = call("/api/run", {"agent": args.agent, "cwd": args.cwd, "cmd": args.cmd,
                                "gpu": args.gpu, "note": args.note, "project": args.project})
        if args.wait:
            out = wait_build(out["id"])
    elif args.action == "build-status":
        out = wait_build(args.id) if args.wait else call(f"/api/build?id={args.id}")
    elif args.action == "builds":
        # note/kind/gpu added 11-24: agents' TIMING / one-heavy-job guards read notes from here and were blind
        q = "?project=" + urllib.request.quote(args.project) if args.project else ""
        out = [{k: j.get(k) for k in ("id", "agent", "status", "step", "position", "exit_code", "tree", "configs", "kind", "gpu", "note",
                                      "project")}
               for j in call("/api/builds" + q)]
    elif args.action.startswith("team"):
        act = {"team": "list", "team-new": "create", "team-send": "send"}.get(args.action) or args.action[5:]
        body = {"action": act, "caller": args.agent}
        for k in ("name", "text", "prompt", "cwd", "color"):
            if getattr(args, k, None):
                body[k] = getattr(args, k)
        out = call("/api/team", body)
    elif args.action == "scratch":
        if args.rescan:
            r = call("/api/scratch/rescan", {"agent": args.agent})
            print(f"rescan requested ({', '.join(r.get('pending', []))}); the job host re-measures within seconds "
                  f"to minutes -- run `harness.py scratch` again for the result")
        snap = call("/api/scratch" + ("?agent=" + urllib.request.quote(args.agent) if args.agent else ""))
        if args.json:
            out = snap
        else:
            print_scratch(snap)
            return
    elif args.action == "board":
        out = board_cmd(args)
    elif args.action == "perf":
        out = perf_cmd(args)
    elif args.action == "build-cancel":
        out = call("/api/build/cancel", {"id": args.id})
    elif args.action == "withdraw":
        # (11-26) agents used `withdraw` to cancel JOBS (3DA #13761, LD #13759): it only withdraws an inbox item,
        # returned ok and cancelled nothing. Refuse when the id is not an inbox item but is a job.
        import sqlite3
        db = sqlite3.connect(os.path.join(os.path.dirname(os.path.abspath(__file__)), "harness.db"), timeout=20)
        is_item = db.execute("SELECT 1 FROM items WHERE id=?", (args.id,)).fetchone()
        is_job = db.execute("SELECT 1 FROM builds WHERE id=?", (args.id,)).fetchone()
        if not is_item and is_job:
            print(json.dumps({"error": f"#{args.id} is a harness JOB, not an inbox item: use build-cancel --id {args.id}"}))
            sys.exit(2)
        out = call("/api/withdraw", {"id": args.id})
    else:
        out = call(f"/api/item?id={args.id}")
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
