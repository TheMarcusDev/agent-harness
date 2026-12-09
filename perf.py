"""DawnTown perf tracker (owner 12-05). The engine's dev-only perf capture (F9: 12 warm-up frames dropped,
240 measured, camera still) posts one RUN per capture to /api/perf/runs; when the harness is down it writes the
same JSON to <project>/Saved/PerfCapture/pending/*.json and the server imports those files on a poll
(harness.config.json `perfImportDirs`), moving each to ../imported/ (or ../rejected/ with a .err note).

Contract shared with EditorFeatures (do not change without telling the Reviewer):
  GET  /api/perf/zones?project=PXLForge  -> {"zones": [...]}
  POST /api/perf/runs  {zone, mode: editor|pie, scene, frames, warmup, resolution: [w, h], preset, giMode, commit,
                        config: "Release" (anything else is refused, 400), time, total/cpu/gpu: {median,p10,p90,mean},
                        cpuZones/gpuZones: {name: {median,p10,p90}}}

Pure functions over an open sqlite connection, plus the file importer.
"""
import datetime
import glob
import hashlib
import json
import math
import os
import shutil
import time

import config

TARGET_MS = 8.33      # 120 fps: green at or under
WARN_MS = 11.1        # 90 fps: amber at or under, red above
MODES = ("editor", "pie")

COLUMNS = (
    ("project", f"TEXT DEFAULT '{config.DEFAULT_PROJECT}'"),
    ("mode", "TEXT DEFAULT 'editor'"),
    ("scene", "TEXT DEFAULT ''"),
    ("config", "TEXT DEFAULT ''"),
    ("commit_sha", "TEXT DEFAULT ''"),
    ("preset", "TEXT DEFAULT ''"),
    ("gi_mode", "TEXT DEFAULT ''"),
    ("res_w", "INTEGER"),
    ("res_h", "INTEGER"),
    ("frames", "INTEGER"),
    ("warmup", "INTEGER"),
    ("time", "TEXT DEFAULT ''"),       # as stamped by the engine
    ("t", "REAL"),                     # the same as epoch seconds (received time if unparseable): sort key
    ("received", "REAL"),
    ("total_median", "REAL"),
    ("total_p10", "REAL"),
    ("total_p90", "REAL"),
    ("total_mean", "REAL"),
    ("cpu_median", "REAL"),
    ("gpu_median", "REAL"),
    ("data", "TEXT DEFAULT '{}'"),     # the whole posted run (zone maps included), JSON
    ("digest", "TEXT DEFAULT ''"),     # sha1 of the canonical body: a retried POST / re-imported file is one run
    ("source", "TEXT DEFAULT 'api'"),  # api | file:<name>
)


def init_db(c):
    c.execute("CREATE TABLE IF NOT EXISTS perf_runs(id INTEGER PRIMARY KEY AUTOINCREMENT, zone TEXT NOT NULL)")
    have = {r[1] for r in c.execute("PRAGMA table_info(perf_runs)")}
    for col, decl in COLUMNS:
        if col not in have:
            c.execute(f"ALTER TABLE perf_runs ADD COLUMN {col} {decl}")
    c.execute("CREATE INDEX IF NOT EXISTS perf_runs_zone ON perf_runs(project, mode, zone, t)")
    c.execute("CREATE INDEX IF NOT EXISTS perf_runs_digest ON perf_runs(digest)")


# ---------------------------------------------------------------- validation

def _num(v, what):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
        raise ValueError(f"{what}: a finite number >= 0")
    return float(v)


def _stats(d, what, required=False):
    if d is None and not required:
        return None
    if not isinstance(d, dict) or "median" not in d:
        raise ValueError(f"{what}: an object with at least median (ms)")
    return {k: _num(d[k], f"{what}.{k}") for k in ("median", "p10", "p90", "mean") if d.get(k) is not None}


def _zones(d, what):
    if d is None:
        return {}
    if not isinstance(d, dict):
        raise ValueError(f"{what}: an object {{name: {{median, p10, p90}}}}")
    return {str(k)[:80]: _stats(v, f"{what}.{k}", True) for k, v in d.items()}


def validate(b):
    """The run as stored, or ValueError (-> 400). config must be Release: a Debug number is 6-9x off and
    would poison the zone's history."""
    if not isinstance(b, dict):
        raise ValueError("body: a JSON object")
    if str(b.get("config", "")) != "Release":
        raise ValueError(f"config must be \"Release\" (got {b.get('config')!r}): perf is measured in Release only")
    zone = str(b.get("zone") or "").strip()
    if not zone:
        raise ValueError("zone required")
    mode = str(b.get("mode") or "").strip().lower()
    if mode not in MODES:
        raise ValueError("mode: editor or pie")
    res = b.get("resolution") or []
    if res and (not isinstance(res, list) or len(res) != 2 or not all(isinstance(x, int) and x > 0 for x in res)):
        raise ValueError("resolution: [width, height]")
    run = dict(b, zone=zone[:80], mode=mode,
               total=_stats(b.get("total"), "total", True), cpu=_stats(b.get("cpu"), "cpu"),
               gpu=_stats(b.get("gpu"), "gpu"), cpuZones=_zones(b.get("cpuZones"), "cpuZones"),
               gpuZones=_zones(b.get("gpuZones"), "gpuZones"))
    for k in ("frames", "warmup"):
        if run.get(k) is not None:
            run[k] = int(_num(run[k], k))
    return run


def _epoch(s, fallback):
    try:
        return datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return fallback


# ---------------------------------------------------------------- writes / reads

def add_run(c, project, body, source="api"):
    """Returns (id, duplicate). Raises ValueError for a run the contract refuses."""
    run = validate(body)
    run.pop("project", None)
    # (12-09) a run that names its own source (EF's --perf-batch: "batch" / RP's "nightly") keeps it; the transport
    # ("api", "file:<name>") is only the fallback
    if isinstance(run.get("source"), str) and run["source"].strip():
        source = run["source"].strip()[:40]
    digest = hashlib.sha1(json.dumps([project, run], sort_keys=True).encode()).hexdigest()
    dup = c.execute("SELECT id FROM perf_runs WHERE digest=?", (digest,)).fetchone()
    if dup:
        return dup[0], True
    now = time.time()
    res = run.get("resolution") or [None, None]
    cur = c.execute(
        "INSERT INTO perf_runs(zone,project,mode,scene,config,commit_sha,preset,gi_mode,res_w,res_h,frames,warmup,time,t,"
        "received,total_median,total_p10,total_p90,total_mean,cpu_median,gpu_median,data,digest,source) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (run["zone"], project, run["mode"], str(run.get("scene") or ""), run["config"], str(run.get("commit") or ""),
         str(run.get("preset") or ""), str(run.get("giMode") or ""), res[0], res[1], run.get("frames"), run.get("warmup"),
         str(run.get("time") or ""), _epoch(run.get("time"), now), now,
         run["total"].get("median"), run["total"].get("p10"), run["total"].get("p90"), run["total"].get("mean"),
         (run["cpu"] or {}).get("median"), (run["gpu"] or {}).get("median"), json.dumps(run), digest, source))
    return cur.lastrowid, False


def zones(c, project, mode=None):
    sql, args = "SELECT DISTINCT zone FROM perf_runs WHERE project=?", [project]
    if mode:
        sql += " AND mode=?"
        args.append(mode)
    return sorted((r[0] for r in c.execute(sql, args)), key=str.lower)


def _summary_row(r):
    return {"id": r["id"], "time": r["time"], "t": r["t"], "total": r["total_median"], "p10": r["total_p10"],
            "p90": r["total_p90"], "cpu": r["cpu_median"], "gpu": r["gpu_median"], "commit": r["commit_sha"],
            "preset": r["preset"], "giMode": r["gi_mode"], "resolution": [r["res_w"], r["res_h"]] if r["res_w"] else None,
            "source": r["source"]}


def summary(c, project, mode):
    """One row per zone: its latest run (median total, cpu, gpu) and the number of runs; worst first. `points` is
    every run's [t, total median] oldest first: the Perf tab's progression graph groups them into sessions (only the
    total is used; cpuZones 'scope: ' entries nest and are never summed)."""
    out = []
    for z in zones(c, project, mode):
        rs = c.execute("SELECT * FROM perf_runs WHERE project=? AND mode=? AND zone=? ORDER BY t DESC, id DESC",
                       (project, mode, z)).fetchall()
        out.append({"zone": z, "runs": len(rs), "latest": _summary_row(rs[0]),
                    "trend": [r["total_median"] for r in reversed(rs[:20])],
                    "points": [[r["t"], r["total_median"]] for r in reversed(rs)]})
    out.sort(key=lambda z: -(z["latest"]["total"] or 0))
    return {"project": project, "mode": mode, "targetMs": TARGET_MS, "warnMs": WARN_MS, "zones": out}


def zone_detail(c, project, zone, mode):
    rs = c.execute("SELECT * FROM perf_runs WHERE project=? AND mode=? AND zone=? ORDER BY t DESC, id DESC",
                   (project, mode, zone)).fetchall()
    if not rs:
        return None
    latest = json.loads(rs[0]["data"] or "{}")
    latest["id"] = rs[0]["id"]
    latest["source"] = rs[0]["source"]
    return {"zone": zone, "mode": mode, "targetMs": TARGET_MS, "warnMs": WARN_MS, "latest": latest,
            "history": [_summary_row(r) for r in rs]}


# ---------------------------------------------------------------- file fallback

def import_dirs():
    """harness.config.json perfImportDirs: project roots (or their PerfCapture/pending dirs), as strings or
    {"dir": ..., "project": ...}. A run's own "project" field wins, then the entry's, then the default project."""
    out = []
    for e in config.CFG.get("perfImportDirs") or []:
        d, p = (e.get("dir", ""), e.get("project", "")) if isinstance(e, dict) else (e, "")
        if not d:
            continue
        d = os.path.abspath(d)
        if os.path.basename(d).lower() != "pending":
            d = os.path.join(d, "Saved", "PerfCapture", "pending")
        out.append((d, p or config.DEFAULT_PROJECT))
    return out


def _move(path, sub, note=None):
    dest_dir = os.path.join(os.path.dirname(os.path.dirname(path)), sub)
    os.makedirs(dest_dir, exist_ok=True)
    dest = os.path.join(dest_dir, os.path.basename(path))
    if os.path.exists(dest):
        stem, ext = os.path.splitext(dest)
        dest = f"{stem}-{int(time.time() * 1000)}{ext}"
    shutil.move(path, dest)
    if note:
        with open(dest + ".err", "w", encoding="utf-8") as f:
            f.write(note)
    return dest


def import_pending(add, log=None, dirs=None, now=None):
    """Imports every settled *.json in the pending dirs via add(project, body, source) -> (id, dup), which may
    raise ValueError. Imported (or duplicate) files go to imported/, refused ones to rejected/ with a .err note.
    A file younger than 2 s may still be being written and waits for the next poll; unreadable JSON is only
    rejected once it is a minute old. Returns the number imported."""
    now = now or time.time()
    n = 0
    for d, project in (dirs if dirs is not None else import_dirs()):
        for path in sorted(glob.glob(os.path.join(d, "*.json"))):
            try:
                age = now - os.path.getmtime(path)
                if age < 2:
                    continue
                try:
                    with open(path, encoding="utf-8-sig") as f:
                        body = json.load(f)
                except ValueError as e:
                    if age >= 60:
                        _move(path, "rejected", f"not JSON: {e}")
                        log and log("perf import: rejected " + os.path.basename(path) + " (not JSON)", "fail", project)
                    continue
                proj = (body.get("project") if isinstance(body, dict) else None) or project
                try:
                    rid, dup = add(proj, body, "file:" + os.path.basename(path))
                except ValueError as e:
                    _move(path, "rejected", str(e))
                    log and log(f"perf import: rejected {os.path.basename(path)}: {e}", "fail", proj)
                    continue
                _move(path, "imported")
                if not dup:
                    n += 1
                    log and log(f"perf run #{rid} imported from {os.path.basename(path)}", "ok", proj)
            except OSError:
                continue   # locked by the writer or vanished: next poll
    return n
