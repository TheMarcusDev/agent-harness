"""Fail-first check for the per-agent disk scratch quota (owner 12-03).

  python tools/test_scratch_quota.py              # the working tree's builds.py/scratch.py
  python tools/test_scratch_quota.py --rev daf6282 # the code before the quota (must FAIL)

Copies builds.py/config.py/scratch.py (from the working tree or `git show REV:`) into a throwaway folder in
this worktree, so every HERE-relative path (harness.db, harness.json, scratch-usage.json) is that folder's:
nothing live is read or written, no agent is messaged, no process is spawned. The folder is deleted at the end.
A fake measurement puts OverAgent at 20 GB, UnderAgent at 5 GB and Reviewer at 50 GB against a 15 GB quota.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GB = 1024 ** 3
REASON = "scratch quota: 20.0 GB > 15 GB -- clean up (harness.py scratch)"


def stage(rev):
    tmp = os.path.join(ROOT, f"_quota_test_{os.getpid()}")
    os.makedirs(tmp)
    for f in ("builds.py", "config.py", "scratch.py"):
        if rev:
            r = subprocess.run(["git", "-C", ROOT, "show", f"{rev}:{f}"], capture_output=True)
            if r.returncode:
                continue   # scratch.py does not exist before the change
            open(os.path.join(tmp, f), "wb").write(r.stdout)
        elif os.path.exists(os.path.join(ROOT, f)):
            shutil.copy(os.path.join(ROOT, f), tmp)
    json.dump({"minFreeDiskGB": 0, "busyCpuPct": 101, "busyMemPct": 101, "buildWorkers": 1,
               "scratchQuotaGB": 15, "scratchQuotaOverrides": {}}, open(os.path.join(tmp, "harness.json"), "w"))
    # agent host on a dead port: no message can reach a live agent; locks in the staging folder
    json.dump({"agentHostPort": 9, "lockDir": os.path.join(tmp, "locks")}, open(os.path.join(tmp, "harness.config.json"), "w"))
    json.dump({"measuredAt": time.time(), "agents": {
        "OverAgent": {"bytes": 20 * GB, "paths": [{"path": "X:/over/build", "kind": "worktree build", "bytes": 20 * GB}]},
        "UnderAgent": {"bytes": 5 * GB, "paths": []},
        "Reviewer": {"bytes": 50 * GB, "paths": []}}, "unowned": []},
        open(os.path.join(tmp, "scratch-usage.json"), "w"))
    return tmp


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rev", default="")
    ap.add_argument("--child", default="", help=argparse.SUPPRESS)
    a = ap.parse_args()
    if a.child:
        return child(a.child, a.rev)
    tmp = stage(a.rev)
    try:   # the checks run in a child process, so every sqlite handle is gone before the folder is deleted
        rc = subprocess.run([sys.executable, os.path.abspath(__file__), "--child", tmp, "--rev", a.rev]).returncode
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("staging folder removed" if not os.path.exists(tmp) else f"WARNING: {tmp} left behind")
    sys.exit(rc)


def child(tmp, rev):
    results = []

    def check(name, ok, got):
        results.append(ok)
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {got}")

    try:
        sys.path.insert(0, tmp)
        import builds
        builds.init_db()
        tree = os.path.join(tmp, "tree")

        def reset():
            builds._exec("DELETE FROM builds")

        def add(agent, kind="build", gpu=0, cmd="", note=""):
            return builds._exec("INSERT INTO builds(agent,tree,configs,kind,cmd,cwd,gpu,note,created,status) "
                                "VALUES(?,?,?,?,?,?,?,?,?,'queued')",
                                (agent, tree, '["Release"]', kind, cmd, tree, gpu, note, time.time()))

        def job(jid):
            return builds._rows("SELECT * FROM builds WHERE id=?", (jid,))[0]

        # 1. over quota: a heavy build is held with the exact reason
        reset(); j = add("OverAgent")
        ok, why = builds.heavy_admit(job(j))
        check("over-quota heavy build held with the exact reason", (not ok) and why == REASON, (ok, why))
        # 1b. a heavy GPU cmd too
        reset(); j = add("OverAgent", "cmd", 1, "python tests/regression/run.py --only x")
        ok, why = builds.heavy_admit(job(j))
        check("over-quota heavy GPU job held", (not ok) and why == REASON, (ok, why))
        # 2. under quota: admitted, and NOT stuck behind the older held job of the over-quota agent
        reset(); add("OverAgent"); j = add("UnderAgent")
        ok, why = builds.heavy_admit(job(j))
        check("under-quota heavy build admitted (not behind the held one)", ok, (ok, why))
        # 3. Reviewer exempt even at 50 GB
        reset(); j = add("Reviewer")
        ok, why = builds.heavy_admit(job(j))
        check("Reviewer exempt", ok, (ok, why))
        # 4. a light job of the over-quota agent is not held: it is not heavy, so heavy_admit never sees it
        reset(); j = add("OverAgent", "cmd", 0, "python tools/summarise.py", "light script")
        heavy = builds.is_heavy(job(j))
        check("over-quota LIGHT job not held (not heavy)", not heavy, {"is_heavy": heavy})
        # 5. the build worker: the oldest build is the over-quota agent's; the under-quota one must start, the held one not
        reset(); jo = add("OverAgent"); ju = add("UnderAgent")
        started = []
        builds._run = lambda jb, slot: started.append(jb["id"])
        builds._take_slot = lambda jb: "fake-slot"
        threading.Thread(target=builds._worker, daemon=True).start()
        t0 = time.time()
        while not started and time.time() - t0 < 8:
            time.sleep(0.2)
        check("build worker starts the under-quota build, skips the held one",
              started[:1] == [ju], {"started": started, "over_step": job(jo)["step"]})
        check("held build shows the reason in its step", job(jo)["step"] == "held: " + REASON, job(jo)["step"])
        # 6. one notification per over-quota episode
        try:
            import scratch
        except ImportError:
            check("one board event + one chat message per episode", False, "no scratch module")
        else:
            ev, msgs = [], []
            cache = scratch.load_cache()
            s = builds.settings()
            for _ in range(3):
                scratch._notify(cache, s, lambda *x: ev.append(x), lambda ag, t: msgs.append((ag, t)))
            first = (len(ev), len(msgs), ev[0][0] if ev else None, ev[0][1] if ev else None)
            cache["agents"]["OverAgent"]["bytes"] = 1 * GB       # cleaned up: episode ends
            scratch._notify(cache, s, lambda *x: ev.append(x), lambda ag, t: msgs.append((ag, t)))
            cache["agents"]["OverAgent"]["bytes"] = 16 * GB      # over again: a NEW episode
            scratch._notify(cache, s, lambda *x: ev.append(x), lambda ag, t: msgs.append((ag, t)))
            check("one board event + one chat message per episode (Reviewer none)",
                  first == (1, 1, "OverAgent", "blocked") and len(ev) == 2 and len(msgs) == 2
                  and "X:/over/build" in msgs[0][1], {"after 3 passes": first, "after re-episode": (len(ev), len(msgs))})
            # 7. the host thread end to end on a staged folder: measure -> over -> one event; clean + rescan -> under
            data = os.path.join(tmp, "root", "loopdata")
            os.makedirs(data)
            with open(os.path.join(data, "blob.bin"), "wb") as f:
                f.write(os.urandom(3 * 1024 * 1024))
            json.dump({"LoopAgent": [data]}, open(scratch.REGISTRY_PATH, "w"))
            st = dict(builds.settings(), scratchRoot=os.path.join(tmp, "root"),
                      scratchQuotaOverrides={"LoopAgent": 0.002}, scratchScanMinutes=60)
            lev = []
            threading.Thread(target=scratch._loop, args=(lambda *x: lev.append(x), lambda: st), daemon=True).start()
            used = lambda: (scratch.load_cache().get("agents") or {}).get("LoopAgent", {}).get("bytes")
            t0 = time.time()
            while (used() or 0) < 3 * 1024 * 1024 and time.time() - t0 < 20:
                time.sleep(0.3)
            over_ev = list(lev)
            held = builds.quota_hold({"agent": "LoopAgent"}, st)
            os.remove(os.path.join(data, "blob.bin"))
            scratch.request_rescan("LoopAgent")
            t0 = time.time()
            while used() and time.time() - t0 < 20:
                time.sleep(0.3)
            check("host thread: measured, held, one event; after clean-up + rescan released",
                  len(over_ev) == 1 and over_ev[0][1] == "blocked" and held.startswith("scratch quota: 0.0 GB > 0.002 GB")
                  and used() == 0 and builds.quota_hold({"agent": "LoopAgent"}, st) == ""
                  and "LoopAgent" not in scratch.load_cache().get("episodes", {}),
                  {"events": len(over_ev), "held": held, "bytes after rescan": used()})
    except Exception as e:
        check("no exception", False, repr(e))
    print(f"{sum(results)}/{len(results)} passed{' (rev ' + rev + ')' if rev else ''}", flush=True)
    os._exit(0 if all(results) else 1)   # the worker thread never ends on its own


if __name__ == "__main__":
    main()
