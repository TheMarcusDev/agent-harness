"""Per-agent DISK SCRATCH QUOTA (owner 12-03: D: fell below the 10 GB disk-stop line three times in one day).

What an agent is charged for:
  * WORKTREE BUILD DIRS: every linked git worktree (its `.git` is a FILE) the agent submitted harness builds or
    jobs from in the last `scratchOwnershipDays` (14) days -- only the tree's `build*` directories, never the
    source. A tree several agents used belongs to the one with most jobs there (ties: the latest). The primary
    checkout, the Reviewer's gate tree, the harness and `scratchExcludeTrees` are nobody's.
  * REGISTERED SCRATCH FOLDERS: harness-scratch.json {agent: [paths]}, maintained by the Reviewer.
  Every byte is counted once: a path nested inside another charged path is measured only as itself.
Folders directly under `scratchRoot` (D:/PXLForge_Art/_tmp) that nobody is charged for and that hold more
than `scratchUnownedGB` are listed as UNOWNED (with their newest file time), never charged to anyone.

Measurement: one background thread in the job host walks the paths with os.scandir (on Windows the directory
listing already carries size and mtime: no per-file stat, no shelling out to du), at most one full pass per
`scratchScanMinutes`, duty-cycled (`scratchScanDuty`) so it never saturates the SATA disk. The result is cached
in scratch-usage.json (read by heavy_admit, the server and harness.py). Nothing here may stop the job host:
every pass is wrapped and logged.

Enforcement lives in builds.heavy_admit: a HEAVY job whose agent is over quota is held (light jobs never are;
the Reviewer is exempt). Each over-quota EPISODE gets one board event (kind blocked) and one chat message.
A quota <= 0 means unlimited for that agent.
"""

import json
import os
import sqlite3
import threading
import time
import traceback
import urllib.request

import config

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(HERE, "harness.db")
REGISTRY_PATH = os.path.join(HERE, "harness-scratch.json")
CACHE_PATH = os.path.join(HERE, "scratch-usage.json")
RESCAN_PATH = os.path.join(HERE, "scratch-rescan.json")
GB = 1024 ** 3

SEED_REGISTRY = {
    "TAAExpert": ["D:/PXLForge_Art/_tmp/taa_review"],
    "RenderPipeline": ["D:/PXLForge_Art/_tmp/g1", "D:/PXLForge_Art/Handoff", "D:/PXLForge_Art/_tmp/gibis"],
    "GameplayBuilder": ["D:/PXLForge_Art/_tmp/bsB"],
    "TechArtist": ["D:/PXLForge_Art/_tmp/aoab"],
    # 12-03 Reviewer: owners of the big folders the first real scan found unowned.
    "EnvironmentArtist": ["D:/PXLForge_Art/_tmp/ea_copy", "D:/PXLForge_Art/_tmp/ea_outdoor", "D:/PXLForge_Art/_tmp/ea_shadow"],
    "LevelDesigner": ["D:/PXLForge_Art/_tmp/ld_s486"],
    "NetCoder": ["D:/PXLForge_Art/_tmp/nc_pacing"],
    "3DArtist": ["D:/PXLForge_Art/_tmp/piano_cap"],
    "EditorFeatures": ["D:/PXLForge_Art/_tmp/noue", "D:/PXLForge_Art/_tmp/sweep"],
}

# Merged into builds.DEFAULTS: a missing harness.json key means these.
DEFAULTS = {
    "scratchQuotaGB": 15,
    "scratchTightenBelowGB": 20,   # (12-04) quotas halve below this much free disk
    "scratchQuotaOverrides": {"RenderPipeline": 25, "TAAExpert": 25, "GameplayBuilder": 20, "TechArtist": 30},
    "scratchScanMinutes": 20,          # at most one full pass per this
    "scratchScanDuty": 0.5,            # fraction of wall time the walker may be busy (sleeps the rest)
    "scratchOwnershipDays": 14,
    "scratchRoot": "D:/PXLForge_Art/_tmp",
    "scratchUnownedGB": 1,
    "scratchExcludeTrees": ["D:/PXLForge_Engine", "D:/pxlforge-review", "D:/PXLForge_Harness"],
    "scratchExempt": ["Reviewer"],
}

SLOW_PASS_S = 600   # a pass longer than this logs a warning

_lock = threading.Lock()
_memo = {"mtime": None, "data": None}


def _norm(p):
    return os.path.normcase(os.path.abspath(p))


def _inside(p, root):
    """normcased p is root or below it."""
    return p == root or p.startswith(root.rstrip("\\/") + os.sep)


# ---------------------------------------------------------------- registry / settings

def load_registry(path=None):
    """{agent: [paths]}; created from SEED_REGISTRY when missing (the Reviewer edits it by hand)."""
    path = path or REGISTRY_PATH
    if not os.path.exists(path):
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(SEED_REGISTRY, f, indent=1)
        except OSError:
            return dict(SEED_REGISTRY)
    try:
        with open(path, encoding="utf-8") as f:
            reg = json.load(f)
        return {str(a): [str(p) for p in (v or [])] for a, v in reg.items() if not str(a).startswith("_")}
    except (OSError, ValueError) as e:
        print(f"[scratch] registry unreadable ({e}); using none", flush=True)
        return {}


def _s(settings, key):
    v = (settings or {}).get(key)
    return DEFAULTS[key] if v is None else v


def exempt(agent, settings=None):
    return agent in set(_s(settings, "scratchExempt")) | {config.CFG.get("coordinator") or "Reviewer"}


def quota_gb(agent, settings=None):
    """(12-04, owner) Quotas shrink with the disk: every agent's quota is HALVED while the scratch disk has less than
    scratchTightenBelowGB free (default 20), so the harness forces clean-ups before the minFreeDiskGB stop line
    (all agents sat under quota on 12-04 while D: fell to 8 GB)."""
    ov = _s(settings, "scratchQuotaOverrides") or {}
    q = float(ov[agent]) if agent in ov else float(_s(settings, "scratchQuotaGB"))
    try:
        import shutil
        root = _s(settings, "scratchRoot") or "D:/"
        free_gb = shutil.disk_usage(os.path.splitdrive(os.path.abspath(root))[0] + "\\").free / GB
        if q > 0 and free_gb < float(_s(settings, "scratchTightenBelowGB") or 20):
            q *= 0.5
    except Exception:
        pass
    return q


# ---------------------------------------------------------------- measurement

class Throttle:
    """Duty cycle: after each directory, once the walker has been busy >= 50 ms, it sleeps so that busy time is
    `duty` of wall time. duty >= 1 disables it (tests)."""

    def __init__(self, duty=0.5):
        self.duty = max(0.05, float(duty))
        self.busy_since = time.perf_counter()
        self.slept = 0.0

    def tick(self):
        if self.duty >= 1:
            return
        busy = time.perf_counter() - self.busy_since
        if busy >= 0.05:
            nap = busy * (1 - self.duty) / self.duty
            time.sleep(nap)
            self.slept += nap
            self.busy_since = time.perf_counter()
        else:
            time.sleep(0)   # yield to the host's other threads


_REPARSE = 0x400


def measure(path, exclude=(), throttle=None, unique=False):
    """(bytes, newest_mtime, files, dirs) under `path`, skipping normcased paths in `exclude`, reparse points
    (junctions/symlinks are never followed) and anything unreadable. Logical file sizes; hard links count per link."""
    throttle = throttle or Throttle(1)
    excl = set(exclude)
    total, newest, files, dirs = 0, 0.0, 0, 0
    stack = [path]
    while stack:
        d = stack.pop()
        dirs += 1
        try:
            with os.scandir(d) as it:
                for e in it:
                    try:
                        st = e.stat(follow_symlinks=False)
                        if getattr(st, "st_file_attributes", 0) & _REPARSE or e.is_symlink():
                            continue
                        if e.is_dir(follow_symlinks=False):
                            if excl and _norm(e.path) in excl:
                                continue
                            stack.append(e.path)
                        else:
                            # (12-03) unique: a file with >1 link (cp -al copy sharing the live project's bytes) costs
                            # nothing; DirEntry.stat leaves st_nlink 0 on Windows, so a full os.stat (scratch dirs only).
                            if unique and os.stat(e.path, follow_symlinks=False).st_nlink > 1:
                                continue
                            total += st.st_size
                            files += 1
                            if st.st_mtime > newest:
                                newest = st.st_mtime
                    except OSError:
                        continue
        except OSError:
            pass
        throttle.tick()
    return total, newest, files, dirs


def _worktree_root(p, cache):
    """The linked git worktree holding p (its `.git` is a file), or None. Pure filesystem, no git."""
    seen = []
    cur = os.path.abspath(p)
    while True:
        if _norm(cur) in cache:
            root = cache[_norm(cur)]
            break
        seen.append(_norm(cur))
        if os.path.isfile(os.path.join(cur, ".git")):
            root = cur
            break
        if os.path.isdir(os.path.join(cur, ".git")):
            root = None   # a primary checkout (or an unrelated repo): nobody's scratch
            break
        parent = os.path.dirname(cur)
        if parent == cur:
            root = None
            break
        cur = parent
    for s in seen:
        cache[s] = root
    return root


def tree_owners(db_path=None, settings=None, now=None):
    """{tree_root: (agent, project, jobs)} from the builds table."""
    db_path = db_path or DB_PATH
    since = (now or time.time()) - 86400 * float(_s(settings, "scratchOwnershipDays"))
    excluded = [_norm(p) for p in _s(settings, "scratchExcludeTrees")] + [_norm(HERE)]
    if config.CFG.get("repo"):
        excluded.append(_norm(config.CFG["repo"]))
    c = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
    try:
        cols = {r[1] for r in c.execute("PRAGMA table_info(builds)")}
        proj = "project" if "project" in cols else "''"
        rows = c.execute(f"SELECT agent, kind, tree, cwd, {proj}, created FROM builds WHERE created>?", (since,)).fetchall()
    finally:
        c.close()
    roots, tally = {}, {}
    for agent, kind, tree, cwd, project, created in rows:
        p = tree if kind == "build" else (cwd or tree)
        if not p or not agent:
            continue
        root = _worktree_root(p, roots)
        if not root or any(_inside(_norm(root), x) for x in excluded):
            continue
        t = tally.setdefault(root, {}).setdefault(agent, [0, 0.0, project or config.DEFAULT_PROJECT])
        t[0] += 1
        t[1] = max(t[1], created or 0)
    out = {}
    for root, by in tally.items():
        agent, (n, _, project) = max(by.items(), key=lambda kv: (kv[1][0], kv[1][1]))
        out[root] = (agent, project, n)
    return out


def _build_dirs(root):
    out = []
    try:
        with os.scandir(root) as it:
            for e in it:
                try:
                    if e.name.lower().startswith("build") and e.is_dir(follow_symlinks=False) \
                            and not (e.stat(follow_symlinks=False).st_file_attributes & _REPARSE):
                        out.append(e.path)
                except (OSError, AttributeError):
                    continue
    except OSError:
        pass
    return sorted(out)


def plan(settings=None, db_path=None, registry=None):
    """[(agent, path, kind, project)] -- every charged path once; nested ones dropped from their parent later."""
    registry = load_registry() if registry is None else registry
    charged = []
    reg_norm = []
    for agent, paths in registry.items():
        for p in paths:
            charged.append((agent, os.path.abspath(p), "scratch", config.DEFAULT_PROJECT))
            reg_norm.append(_norm(p))
    for root, (agent, project, n) in sorted(tree_owners(db_path, settings).items()):
        for bd in _build_dirs(root):
            if any(_inside(_norm(bd), r) for r in reg_norm):
                continue   # inside a registered scratch folder: charged there
            charged.append((agent, bd, f"worktree build ({n} jobs/{int(_s(settings, 'scratchOwnershipDays'))}d)", project))
    # one entry per path (a path registered twice is charged to its first owner)
    seen, uniq = set(), []
    for c in charged:
        k = _norm(c[1])
        if k not in seen:
            seen.add(k)
            uniq.append(c)
    return uniq


def scan(settings=None, db_path=None, registry=None, only_agent=None, duty=None):
    """One measurement pass. Returns the cache dict (agents, unowned, measuredAt, durationS)."""
    t0 = time.time()
    thr = Throttle(_s(settings, "scratchScanDuty") if duty is None else duty)
    items = plan(settings, db_path, registry)
    norms = [_norm(p) for _, p, _, _ in items]
    agents = {}
    for agent, path, kind, project in items:
        if only_agent and agent != only_agent:
            continue
        a = agents.setdefault(agent, {"bytes": 0, "paths": [], "project": project})
        if not os.path.isdir(path):
            a["paths"].append({"path": path, "kind": kind, "bytes": 0, "missing": True})
            continue
        me = _norm(path)
        nested = {n for n in norms if n != me and _inside(n, me)}
        b, newest, nf, nd = measure(path, nested, thr, unique=(kind != "build"))
        a["bytes"] += b
        a["paths"].append({"path": path, "kind": kind, "bytes": b, "newest": newest, "files": nf, "dirs": nd})
    for a in agents.values():
        a["paths"].sort(key=lambda x: -x["bytes"])
    for agent in (registry if registry is not None else load_registry()):
        if not only_agent or agent == only_agent:
            agents.setdefault(agent, {"bytes": 0, "paths": [], "project": config.DEFAULT_PROJECT})
    if only_agent:   # an agent that deleted every charged dir must read 0, not keep its old number
        agents.setdefault(only_agent, {"bytes": 0, "paths": [], "project": config.DEFAULT_PROJECT})
    unowned = None
    if not only_agent:
        unowned = []
        root = _s(settings, "scratchRoot")
        min_b = float(_s(settings, "scratchUnownedGB")) * GB
        try:
            kids = sorted(os.path.abspath(e.path) for e in os.scandir(root) if e.is_dir(follow_symlinks=False))
        except OSError:
            kids = []
        for k in kids:
            kn = _norm(k)
            if any(_inside(kn, n) for n in norms):
                continue   # charged (or inside a charged path)
            nested = {n for n in norms if _inside(n, kn)}
            b, newest, nf, nd = measure(k, nested, thr, unique=True)
            if b >= min_b:
                unowned.append({"path": k, "bytes": b, "newest": newest, "files": nf,
                                "note": "charged paths inside excluded" if nested else ""})
        unowned.sort(key=lambda x: -x["bytes"])
    dur = time.time() - t0
    return {"measuredAt": time.time(), "durationS": round(dur, 1), "sleptS": round(thr.slept, 1),
            "agents": agents, "unowned": unowned,
            "warning": f"scan pass took {dur / 60:.1f} min (> {SLOW_PASS_S // 60} min)" if dur > SLOW_PASS_S else ""}


# ---------------------------------------------------------------- cache (one writer: the job host)

def load_cache(path=None):
    path = path or CACHE_PATH
    try:
        m = os.path.getmtime(path)
    except OSError:
        return {}
    with _lock:
        if _memo.get("path") == path and _memo["mtime"] == m:
            return _memo["data"]
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    with _lock:
        _memo.update(path=path, mtime=m, data=data)
    return data


def _save_cache(data, path=None):
    path = path or CACHE_PATH
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    os.replace(tmp, path)


def over_quota(agent, settings=None, cache=None):
    """(used_gb, quota_gb) when `agent` is over its quota per the last measurement, else None."""
    if not agent or exempt(agent, settings):
        return None
    q = quota_gb(agent, settings)
    if q <= 0:
        return None
    a = ((cache if cache is not None else load_cache()).get("agents") or {}).get(agent)
    if not a:
        return None
    used = a.get("bytes", 0) / GB
    return (used, q) if used > q else None


def hold_reason(agent, settings=None, cache=None):
    o = over_quota(agent, settings, cache)
    return f"scratch quota: {o[0]:.1f} GB > {o[1]:g} GB -- clean up (harness.py scratch)" if o else ""


def snapshot(settings=None, cache=None):
    """For /api/scratch, the dashboard and harness.py: agents sorted by usage, with quota and breakdown."""
    import shutil
    c = cache if cache is not None else load_cache()
    rows = []
    for agent, a in (c.get("agents") or {}).items():
        q = quota_gb(agent, settings)
        used = a.get("bytes", 0) / GB
        rows.append({"agent": agent, "usedGB": round(used, 2), "quotaGB": q, "exempt": exempt(agent, settings),
                     "over": bool(over_quota(agent, settings, c)), "notified": agent in (c.get("episodes") or {}),
                     "paths": [{"path": p["path"], "kind": p["kind"], "GB": round(p["bytes"] / GB, 2),
                                "newest": p.get("newest", 0), "missing": p.get("missing", False)} for p in a.get("paths", [])]})
    rows.sort(key=lambda r: -r["usedGB"])
    try:
        free = shutil.disk_usage((settings or {}).get("diskPath", "D:\\")).free / GB
    except OSError:
        free = None
    return {"measuredAt": c.get("measuredAt"), "durationS": c.get("durationS"), "warning": c.get("warning", ""),
            "scanning": c.get("scanning", False), "diskFreeGB": None if free is None else round(free, 1),
            "agents": rows,
            "unowned": [{"path": u["path"], "GB": round(u["bytes"] / GB, 2), "newest": u.get("newest", 0),
                         "note": u.get("note", "")} for u in (c.get("unowned") or [])]}


def request_rescan(agent):
    """Server side of `harness.py scratch --rescan`: the host picks it up within ~5 s."""
    try:
        with open(RESCAN_PATH, encoding="utf-8") as f:
            want = set(json.load(f))
    except (OSError, ValueError):
        want = set()
    want.add(agent or "*")
    with open(RESCAN_PATH, "w", encoding="utf-8") as f:
        json.dump(sorted(want), f)
    return sorted(want)


def _take_rescans():
    try:
        tmp = RESCAN_PATH + ".taken"
        os.replace(RESCAN_PATH, tmp)
        with open(tmp, encoding="utf-8") as f:
            want = json.load(f)
        os.remove(tmp)
        return [str(a) for a in want]
    except (OSError, ValueError):
        return []


# ---------------------------------------------------------------- host thread

def _send_chat(agent, text):
    url = f"http://127.0.0.1:{config.CFG['agentHostPort']}/agent/{urllib.request.quote(agent)}/send"
    req = urllib.request.Request(url, data=json.dumps({"text": text}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except Exception as e:
        return str(e)[:80]


def _notify(cache, settings, on_event, send=_send_chat):
    """One board event + one chat message per over-quota episode; an agent back under quota ends its episode."""
    episodes = cache.setdefault("episodes", {})
    for agent, a in (cache.get("agents") or {}).items():
        o = over_quota(agent, settings, cache)
        if not o:
            episodes.pop(agent, None)
            continue
        if agent in episodes:
            continue
        episodes[agent] = time.time()
        lines = [f"  {p['bytes'] / GB:7.1f} GB  {p['path']}  [{p['kind']}]" for p in a.get("paths", []) if p.get("bytes")]
        text = (f"scratch quota: {o[0]:.1f} GB > {o[1]:g} GB -- your HEAVY harness jobs (builds, --gpu, run-checks, "
                f"bakes...) are HELD until you clean up. Light jobs still run.")
        if on_event:
            try:
                on_event(agent, "blocked", text, "fail", a.get("project") or config.DEFAULT_PROJECT)
            except Exception:
                traceback.print_exc()
        if send:
            send(agent, "[Harness: scratch quota] " + text + "\nWhat you are charged for (measured "
                 + time.strftime("%H:%M", time.localtime(cache.get("measuredAt") or time.time())) + "):\n"
                 + "\n".join(lines) + "\nDelete what you no longer need (stale build dirs of worktrees you finished with, "
                 "old captures), then `python " + os.path.join(HERE, "harness.py").replace(os.sep, "/") + " scratch --rescan --agent "
                 + agent + f"` to re-measure now (otherwise the next pass, <= {_s(settings, 'scratchScanMinutes'):g} min). "
                 "Ask the Reviewer if the quota itself is wrong.")


def _merge_agent(cache, part):
    for agent, a in part["agents"].items():
        cache.setdefault("agents", {})[agent] = a


def _loop(on_event, settings_fn):
    last_full = 0.0
    while True:
        try:
            s = settings_fn()
            period = 60 * float(_s(s, "scratchScanMinutes"))
            want = _take_rescans()
            if time.time() - last_full >= period or "*" in want:
                last_full = time.time()
                prev = load_cache()
                _save_cache(dict(prev, scanning=True))
                cache = scan(s)
                cache["episodes"] = prev.get("episodes", {})
                if cache["warning"]:
                    print(f"[scratch] WARNING {cache['warning']}", flush=True)
                _notify(cache, s, on_event)
                _save_cache(cache)
                last_full = time.time()   # the period counts from the END of a pass: the disk rests a full period
                print(f"[scratch] pass {cache['durationS']} s, {len(cache['agents'])} agents, "
                      f"{len(cache['unowned'])} unowned", flush=True)
            elif want:
                cache = json.loads(json.dumps(load_cache()))   # never mutate the memoised copy readers share
                for agent in want:
                    _merge_agent(cache, scan(s, only_agent=agent))
                _notify(cache, s, on_event)
                _save_cache(cache)
        except Exception:
            print("[scratch] pass failed (job host continues):", flush=True)
            traceback.print_exc()
            try:
                c = load_cache()
                if c.get("scanning"):
                    _save_cache(dict(c, scanning=False))
            except Exception:
                pass
            time.sleep(60)
        time.sleep(5)


def start(on_event, settings_fn):
    """Job host only (host.py). A daemon thread: if it dies, jobs keep running on the last measurement."""
    threading.Thread(target=_loop, args=(on_event, settings_fn), daemon=True, name="scratch-quota").start()


# ---------------------------------------------------------------- standalone

def _print(snap):
    t = snap.get("measuredAt")
    print(f"measured {time.strftime('%Y-%m-%d %H:%M', time.localtime(t)) if t else 'never'}"
          f"{' (pass ' + str(snap.get('durationS')) + ' s)' if snap.get('durationS') is not None else ''}"
          f"{' -- scanning now' if snap.get('scanning') else ''}   D: free {snap.get('diskFreeGB')} GB")
    if snap.get("warning"):
        print("WARNING:", snap["warning"])
    for r in snap["agents"]:
        flag = "EXEMPT" if r["exempt"] else ("OVER" if r["over"] else "ok")
        q = "unlimited" if r["quotaGB"] <= 0 else f"{r['quotaGB']:g} GB"
        print(f"{r['agent']:<18} {r['usedGB']:8.1f} GB / {q:<9} {flag}")
        for p in r["paths"]:
            print(f"    {p['GB']:8.2f} GB  {p['path']}  [{p['kind']}{', missing' if p['missing'] else ''}]")
    print("UNOWNED under scratchRoot (not charged):" if snap["unowned"] else "no unowned folders over the threshold")
    for u in snap["unowned"]:
        print(f"    {u['GB']:8.2f} GB  {u['path']}  newest file {time.strftime('%Y-%m-%d %H:%M', time.localtime(u['newest'])) if u['newest'] else '-'}"
              f"{'  (' + u['note'] + ')' if u['note'] else ''}")


if __name__ == "__main__":
    # Standalone, read-only: python scratch.py --db <copy of harness.db> [--duty 0.5] [--out result.json]
    import argparse
    import builds
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DB_PATH)
    ap.add_argument("--duty", type=float, default=None)
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    st = builds.settings()
    res = scan(st, db_path=a.db, duty=a.duty)
    if a.out:
        _save_cache(res, a.out)
    _print(snapshot(st, res))
