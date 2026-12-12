"""Build queue worker for the Agent Harness.

Agents submit builds; the harness runs them one (or two) at a time, in arrival order. Jobs run as
children of host.py -- a long-lived process separate from the web server, so restarting the
dashboard never kills a job -- not of an agent's shell, so Claude Code's low-memory reaper
-- which kills background commands of idle agent sessions -- cannot kill it: an agent's wait can be
reaped and the build still finishes, with its log and exit code kept here.

Concurrency is decided by MEASUREMENT, not a fixed rule: a job starts only while fewer than
`workers` are running AND free commit (the Windows commit limit minus the committed bytes, which
is what an out-of-memory build actually runs out of) is at least `minCommitGB`. A second worker is
therefore used only when the machine has room for it.

It also takes a build-lock slot (a build.N.lock file in the configured lockDir), so a project
script that takes the same slots by hand is never overrun, and waits for a harness build the same way.
"""

import ctypes
import json
import os
import sqlite3
import subprocess
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(HERE, "harness.db")
LOG_DIR = os.path.join(HERE, "build-logs")
SETTINGS_PATH = os.path.join(HERE, "harness.json")
import config
import scratch   # (12-03, owner) per-agent disk scratch quota: measured by a host thread, enforced in heavy_admit
LOCK_DIR = config.CFG["lockDir"]
COORDINATOR = config.CFG["coordinator"]
DEFAULTS = {"buildWorkers": 1, "minCommitGB": 12, "buildParallel": 3, "buildLockSlots": 2, "minCmdCommitGB": 8,
            # (11-25, owner) ONE HEAVY JOB AT A TIME, quantified -- see heavy_admit().
            "busyCpuPct": 70, "busyMemPct": 85,          # machine counts as busy at/above these (30 s CPU average)
            "secondCpuPct": 45, "secondMemPct": 70,      # a 2nd CPU-heavy job only below these
            "jobCpuCapPct": 80,                          # Job Object hard CPU cap per harness job (0 = off)
            "overlapCpuCapPct": 45,                      # cap of the ONE CPU-heavy job allowed beside a GPU job
            "heavyMaxWaitMin": 30,                       # an EXTERNAL busy machine delays a heavy job at most this
            "heavyPattern": r"^(?![\s\S]*(?:CHAIN \(runner\)|gate-chain\.sh))[\s\S]*(?:run-checks|run_checks|cycles|blender|kimodo|bake|cmake --build|prim-guarded|primary rebuild|remotion|animatic)"}
DEFAULTS.update(scratch.DEFAULTS)   # scratchQuotaGB, scratchQuotaOverrides, scan cadence... (see scratch.py)

_lock = threading.Lock()
_procs = {}            # job id -> Popen of the running build
_on_event = None       # callback(agent, kind, text, status) for the activity log


def settings():
    s = dict(DEFAULTS)
    try:
        with open(SETTINGS_PATH, encoding="utf-8") as f:
            s.update(json.load(f))
    except (OSError, ValueError):
        pass
    return s


def save_settings(update):
    s = settings()
    if 'buildWorkers' in update:
        s['buildWorkers'] = 2 if int(update['buildWorkers']) >= 2 else 1
    if 'minCommitGB' in update:
        s['minCommitGB'] = max(4, min(40, int(update['minCommitGB'])))
    with open(SETTINGS_PATH, 'w', encoding='utf-8') as f:
        json.dump(s, f)
    return s


def _db():
    c = sqlite3.connect(DB_PATH, timeout=10)
    c.row_factory = sqlite3.Row
    # WAL + synchronous=NORMAL: a commit no longer waits for an fsync, which took 2.5-5 s per write
    # while builds kept the disk busy (an inbox answer took 39 s to reach its agent). WAL keeps the
    # database consistent; at worst the last commits before a power cut are lost.
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    return c


def init_db(on_event=None):
    global _on_event
    if on_event:
        _on_event = on_event
    os.makedirs(LOG_DIR, exist_ok=True)
    with _db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS builds(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agent TEXT NOT NULL,
            tree TEXT NOT NULL,             -- worktree root, e.g. C:\\src\\myproject
            configs TEXT NOT NULL,          -- JSON list, e.g. ["Debug","Release"]
            target TEXT DEFAULT '',         -- optional --target
            configure INTEGER DEFAULT 0,    -- run cmake -S . -B build first
            note TEXT DEFAULT '',
            status TEXT DEFAULT 'queued',   -- queued | running | ok | fail | cancelled
            exit_code INTEGER,
            step TEXT DEFAULT '',           -- which config is building now
            slot TEXT DEFAULT '',
            log TEXT DEFAULT '',
            created REAL, started REAL, finished REAL
        );
        """)
        cols = {r[1] for r in c.execute('PRAGMA table_info(builds)')}
        for col, decl in (('build_dir', "TEXT DEFAULT ''"), ('kind', "TEXT DEFAULT 'build'"), ('cmd', "TEXT DEFAULT ''"),
                          ('cwd', "TEXT DEFAULT ''"), ('gpu', 'INTEGER DEFAULT 0')):
            if col not in cols:
                c.execute(f'ALTER TABLE builds ADD COLUMN {col} {decl}')
        add_project_columns(c)


def add_project_columns(c):
    """Idempotent: every table that holds per-project rows gets `project`; existing rows (and every writer
    that does not name one) belong to the default project. The server and the job host both run this at
    startup, so either may start first. The server creates events/items/agents; a missing one is skipped."""
    for table in ("builds", "events", "items", "agents"):
        cols = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
        if cols and "project" not in cols:
            c.execute(f"ALTER TABLE {table} ADD COLUMN project TEXT DEFAULT '{config.DEFAULT_PROJECT}'")


def start_host(on_event):
    """Host process only. Recovers what the previous host left: a build or a job still WAITING for the
    GPU never started, so it is simply queued again (a rebuild is idempotent too); a command job that
    had started is marked failed, since re-running an arbitrary command is not known to be safe."""
    global _on_event
    _on_event = on_event
    init_db()
    _kill_orphan_acquires()
    # (11-26) A restart kills running builds before _release_slot runs, leaving their build.N.lock: with both
    # slots stale nothing ever starts again (happened 00:15). Harness-owned slots are stale by definition here.
    for n in range(1, 9):
        path = os.path.join(LOCK_DIR, f"build.{n}.lock")
        try:
            if open(path, encoding="utf-8", errors="replace").read().startswith("Harness:"):
                os.remove(path)
        except OSError:
            pass
    now = time.time()
    _exec("UPDATE builds SET status='queued', step='', note=note||' [requeued: host restarted]' "
          "WHERE status IN ('running','waiting') AND kind='build'")
    _exec("UPDATE builds SET status='queued', note=note||' [requeued: host restarted while waiting]' "
          "WHERE status='waiting' AND kind='cmd'")
    _exec("UPDATE builds SET status='fail', exit_code=-2, finished=?, note=note||' [host restarted mid-run]' "
          "WHERE status='running' AND kind='cmd'", (now,))
    for fn in (_worker, _cmd_dispatcher, _cancel_watcher, _cpu_sampler, _recap_loop):
        threading.Thread(target=fn, daemon=True).start()


# ---- (11-25, owner) ONE HEAVY JOB AT A TIME, quantified. The 11-20 and 10-23 freezes both had an all-core
# CPU job beside a GPU job. HEAVY = a build, any gpu job, or a cmd whose note/cmd matches heavyPattern
# (run-checks, Cycles, Blender, Kimodo, bakes). Rules:
#   1. Heavy jobs start oldest-first across builds and cmds (one FIFO), so neither kind starves the other.
#   2. Never a GPU job beside a CPU-heavy job, nor a CPU-heavy job beside a running GPU job.
#   3. A second CPU-heavy job only while the machine measures below secondCpuPct / secondMemPct.
#   4. Nothing heavy in the harness but the machine busy (>= busyCpuPct / busyMemPct, e.g. an agent's own
#      Blender): wait, at most heavyMaxWaitMin, then go.
#   5. Every harness job runs under a Job Object hard CPU cap (jobCpuCapPct) so the editor/driver keep headroom.
# Light cmds (gate runners, single-thread checks, scripts) keep the old commit-headroom rule plus busyCpuPct.
class _FT(ctypes.Structure):
    _fields_ = [("lo", ctypes.c_ulong), ("hi", ctypes.c_ulong)]


_cpu_hist = []          # (time, busy %) samples ~2 s apart, last 90 s
_heavy_wait_since = {}  # job id -> first time it was refused only because of an external busy machine
_gpu_holding = set()    # gpu job ids holding gpu.lock while a CPU-heavy job finishes (the lock freer must not free them)


def _ft(f):
    return (f.hi << 32) | f.lo


def _cpu_sampler():
    prev = None
    while True:
        try:
            i, k, u = _FT(), _FT(), _FT()
            ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(i), ctypes.byref(k), ctypes.byref(u))
            cur = (_ft(i), _ft(k), _ft(u))
            if prev:
                idle = cur[0] - prev[0]
                total = (cur[1] - prev[1]) + (cur[2] - prev[2])   # kernel time includes idle time
                if total > 0:
                    with _lock:
                        _cpu_hist.append((time.time(), 100.0 * (total - idle) / total))
                        del _cpu_hist[:-45]
            prev = cur
        except Exception:
            pass
        time.sleep(2)


def cpu_avg(window=30):
    now = time.time()
    with _lock:
        v = [p for t, p in _cpu_hist if now - t <= window]
    return sum(v) / len(v) if v else 0.0


def mem_load():
    m = _MEM()
    m.dwLength = ctypes.sizeof(_MEM)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
    return float(m.dwMemoryLoad)


def is_heavy(job):
    if job["kind"] == "build" or job["gpu"]:
        return True
    import re
    return bool(re.search(settings()["heavyPattern"], f"{job['note'] or ''} {job['cmd'] or ''}", re.I))


def quota_hold(job, s=None):
    """(12-03, owner) '' or the reason a HEAVY job of an agent over its scratch quota is held (Reviewer exempt).
    Never raises: a broken measurement must not stop the queue."""
    try:
        return scratch.hold_reason(job["agent"], s or settings())
    except Exception:
        return ""


def exclusive_hold(job, s=None):
    """(12-05, owner) Exclusive perf window: harness.json "exclusive": {"agent": A, "since": t0, "until": t1}.
    While open, ONLY a --gpu job of agent A whose note contains PERF-EXCLUSIVE may start, and only once nothing else
    runs (gate runners excepted: they only wait). The queue takes gpu.lock for it like any gpu job (no lock taken
    inside a script). The window closes itself when that job finishes or at `until`. '' = not held."""
    s = s or settings()
    ex = s.get("exclusive") or {}
    if not ex.get("agent"):
        # (12-09) a PERF-EXCLUSIVE job never starts without its window: twice that night one started on a free GPU with
        # CPU-heavy jobs beside it and measured noise. The Reviewer opens the window (harness.json "exclusive").
        if job["gpu"] and "PERF-EXCLUSIVE" in (job["note"] or ""):
            return "PERF-EXCLUSIVE: waiting for the Reviewer to open its exclusive window"
        return ""
    now = time.time()
    done = _rows("SELECT id FROM builds WHERE agent=? AND gpu=1 AND note LIKE '%PERF-EXCLUSIVE%' AND COALESCE(finished, created)>=? "
                 "AND status IN ('ok','fail','cancelled')", (ex["agent"], ex.get("since", 0)))
    if done or now > ex.get("until", now + 1):
        _close_exclusive("job #%d finished" % done[0]["id"] if done else "timeout")
        return ""
    if "CHAIN (runner)" in (job["note"] or ""):
        return ""
    mine = job["agent"] == ex["agent"] and job["gpu"] and "PERF-EXCLUSIVE" in (job["note"] or "")
    if not mine:
        return f"exclusive perf window for {ex['agent']}"
    others = [j for j in _rows("SELECT * FROM builds WHERE status IN ('running','waiting') AND id<>?", (job["id"],))
              if "CHAIN (runner)" not in (j["note"] or "")]
    if others:
        return f"exclusive: waiting for {len(others)} running job(s) to finish (#{others[0]['id']})"
    return ""


def _close_exclusive(why):
    try:
        with open(SETTINGS_PATH, encoding="utf-8") as f:
            d = json.load(f)
        ex = d.pop("exclusive", None)
        if not ex:
            return
        with open(SETTINGS_PATH + ".tmp", "w", encoding="utf-8") as f:
            json.dump(d, f, indent=2)
        os.replace(SETTINGS_PATH + ".tmp", SETTINGS_PATH)
        if _on_event:
            _on_event("Harness", "note", f"PERF-EXCLUSIVE window for {ex.get('agent')} closed ({why}); queue open", "")
    except Exception:
        pass


def heavy_admit(job):
    """(ok, reason) for starting heavy `job` now."""
    s = settings()
    why = exclusive_hold(job, s)
    if why:
        return False, why
    if (s.get("exclusive") or {}).get("agent") and "PERF-EXCLUSIVE" in (job["note"] or ""):
        return True, "exclusive perf window"
    # (11-26) Disk stop line: builds and captures fill D:; hold every heavy job below minFreeDiskGB.
    import shutil
    free_gb = shutil.disk_usage(s.get("diskPath", config.CFG["disk"])).free / 1024 ** 3
    if free_gb < s.get("minFreeDiskGB", 10):
        return False, f"disk stop: {free_gb:.1f} GB free < {s.get('minFreeDiskGB', 10)} GB"
    why = quota_hold(job, s)
    if why:
        return False, why
    # A quota-held job never blocks the FIFO: it is not "older" than anyone while its agent is over quota.
    # (12-12) Gate steps first: the Reviewer's gate jobs (note 'gate ...') jump the FIFO of their class, so a landing
    # batch is not held an hour behind agents' validation/timing runs.
    queued = [j for j in _rows("SELECT * FROM builds WHERE status='queued' "
                               "ORDER BY (agent='Reviewer' AND note LIKE 'gate %') DESC, id") if is_heavy(j) and not quota_hold(j, s)]
    # (12-12) Nor does a PERF-EXCLUSIVE job still waiting for its window: it would hold every later GPU job hostage
    # while its agent's own build runs (TA 17133 blocked NC/EF GPU jobs for an hour).
    if not (s.get("exclusive") or {}).get("agent"):
        queued = [j for j in queued if not (j["gpu"] and "PERF-EXCLUSIVE" in (j["note"] or "")) or j["id"] == job["id"]]
    # (11-26) FIFO PER CLASS: a CPU-heavy job no longer waits behind a GPU job that waits for the GPU (that
    # head-of-line block made the GPU+build overlap useless). Starvation guard below: no 2nd CPU-heavy job
    # starts while a GPU job is queued, so the GPU's "max 1 CPU-heavy beside it" can always be met.
    same = [j for j in queued if bool(j["gpu"]) == bool(job["gpu"])]
    if same and same[0]["id"] != job["id"]:
        return False, f"behind older {'GPU' if job['gpu'] else 'CPU-heavy'} job #{same[0]['id']}"
    # (11-26) a dispatched gpu job sits in 'waiting' while it takes gpu.lock: it owns the GPU turn already.
    claimed = [j for j in _rows("SELECT * FROM builds WHERE status='waiting' AND gpu=1 AND id<>?", (job["id"],))]
    gpu_waiting = any(j["gpu"] for j in queued) or bool(claimed)
    running = [j for j in _rows("SELECT * FROM builds WHERE status='running' AND id<>?", (job["id"],)) if is_heavy(j)]
    cpu, mem = cpu_avg(), mem_load()
    if running:
        _heavy_wait_since.pop(job["id"], None)
        gpu_run = [j for j in running if j["gpu"]]
        cpu_run = [j for j in running if not j["gpu"]]
        # (11-26, owner) ONE GPU job may overlap ONE CPU-heavy job; while they overlap the CPU job runs under the
        # overlapCpuCapPct hard cap (_recap_loop), so the machine is never all-core busy beside the GPU.
        if job["gpu"]:
            if gpu_run or claimed:
                return False, f"GPU busy (#{(gpu_run or claimed)[0]['id']})"
            if len(cpu_run) > 1:
                return False, f"GPU waits: {len(cpu_run)} CPU-heavy jobs running (max 1 beside the GPU)"
            return True, f"beside CPU-heavy #{cpu_run[0]['id']} (capped {s['overlapCpuCapPct']}%)"
        if gpu_run:
            if cpu_run:
                return False, f"one CPU-heavy job already runs beside GPU job #{gpu_run[0]['id']}"
            return True, f"beside GPU job #{gpu_run[0]['id']} (capped {s['overlapCpuCapPct']}%)"
        if gpu_waiting:
            return False, "a GPU job is queued: no second CPU-heavy job (keeps room for the GPU)"
        if len(running) >= 2 or cpu >= s["secondCpuPct"] or mem >= s["secondMemPct"]:
            return False, (f"second heavy job needs cpu<{s['secondCpuPct']}% mem<{s['secondMemPct']}% "
                           f"(cpu {cpu:.0f}%, mem {mem:.0f}%)")
        return True, f"second heavy job (cpu {cpu:.0f}%, mem {mem:.0f}%)"
    if job["gpu"] and claimed:
        return False, f"GPU busy (#{claimed[0]['id']} is taking gpu.lock)"
    if cpu >= s["busyCpuPct"] or mem >= s["busyMemPct"]:
        first = _heavy_wait_since.setdefault(job["id"], time.time())
        if time.time() - first < 60 * s["heavyMaxWaitMin"]:
            return False, f"machine busy outside the harness (cpu {cpu:.0f}%, mem {mem:.0f}%)"
    _heavy_wait_since.pop(job["id"], None)
    return True, f"cpu {cpu:.0f}%, mem {mem:.0f}%"


_JOBOBJECT_CPU_RATE = 15


class _CpuRate(ctypes.Structure):
    _fields_ = [("ControlFlags", ctypes.c_ulong), ("CpuRate", ctypes.c_ulong)]


def _cap_pct_for(jid):
    """80% normally; overlapCpuCapPct for a CPU-heavy job while a GPU job runs."""
    s = settings()
    try:
        r = _rows("SELECT * FROM builds WHERE id=?", (jid,))
        if r and not r[0]["gpu"] and is_heavy(r[0]) and _rows("SELECT id FROM builds WHERE status='running' AND gpu=1"):
            return int(s["overlapCpuCapPct"])
    except Exception:
        pass
    return int(s.get("jobCpuCapPct") or 0)


def _set_cap(job_handle, pct):
    if not job_handle:
        return
    if pct <= 0 or pct >= 100:
        info = _CpuRate(0, 0)                  # cap off
    else:
        info = _CpuRate(0x1 | 0x4, pct * 100)  # ENABLE | HARD_CAP; rate in 1/100 % of the whole machine
    _K32.SetInformationJobObject(ctypes.c_void_p(job_handle), _JOBOBJECT_CPU_RATE, ctypes.byref(info),
                                 ctypes.sizeof(info))


_caps = {}   # job id -> cap currently applied


def _cap_job(job_handle, jid=None):
    pct = _cap_pct_for(jid) if jid is not None else int(settings().get("jobCpuCapPct") or 0)
    _set_cap(job_handle, pct)
    if jid is not None:
        _caps[jid] = pct


def _recap_loop():
    """(11-26) Re-applies each running job's cap when a GPU job starts/ends beside it."""
    while True:
        try:
            with _lock:
                live = dict(_jobs)
            for jid, h in live.items():
                pct = _cap_pct_for(jid)
                if _caps.get(jid) != pct:
                    _set_cap(h, pct)
                    _caps[jid] = pct
            for jid in list(_caps):
                if jid not in live:
                    _caps.pop(jid, None)
        except Exception:
            pass
        time.sleep(3)


def _kill_orphan_acquires():
    """A gpu.lock acquire started by a PREVIOUS host survives it (only python.exe is killed) and goes on
    waiting in the FIFO queue. When its turn comes it takes the lock as 'H<job>-<agent>' and exits,
    with nothing left to run the job or release the lock -- and the requeued copy of that job then waits
    forever behind its own ghost. That stalled the whole queue for 36 min once. Every harness-named
    acquire alive at host start is such an orphan, so end them all before requeueing."""
    ps = ("Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'powershell.exe' -and "
          "$_.CommandLine -match 'gpu-lock\\.ps1' -and $_.CommandLine -match ' acquire H\\d+-' } | "
          "ForEach-Object { Stop-Process -Id $_.ProcessId -Force }")
    subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True,
                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


def _rows(sql, args=()):
    with _lock, _db() as c:
        return [dict(r) for r in c.execute(sql, args).fetchall()]


def _exec(sql, args=()):
    with _lock, _db() as c:
        return c.execute(sql, args).lastrowid


def find_build_dir(tree, explicit=""):
    """Each worktree names its build dir differently (build, build-gameplay, ...): use the explicit one,
    else the one holding a CMakeCache.txt, preferring build-<worktree suffix>."""
    if explicit:
        return explicit
    suffix = os.path.basename(tree).split('-', 1)[-1]
    for name in (f'build-{suffix}', 'build') + tuple(sorted(d for d in os.listdir(tree) if d.startswith('build-'))):
        if os.path.isfile(os.path.join(tree, name, 'CMakeCache.txt')):
            return name
    return 'build'


def _check_project(project, what):
    """Builds and GPU jobs take build-lock / gpu.lock, which belong to the default project's machine
    discipline: any other project runs plain command jobs only."""
    if (project or config.DEFAULT_PROJECT) != config.DEFAULT_PROJECT:
        raise ValueError(f"project {project}: {what} are {config.DEFAULT_PROJECT}-only (they take its locks); "
                         f"use a plain `run` job without --gpu")


def submit(agent, tree, configs, target="", configure=False, note="", build_dir="", project=None):
    _check_project(project, "cmake builds")
    tree = os.path.abspath(tree)
    if not os.path.isfile(os.path.join(tree, "CMakeLists.txt")):
        raise ValueError(f"{tree} has no CMakeLists.txt")
    build_dir = find_build_dir(tree, build_dir)
    if not configure and not os.path.isfile(os.path.join(tree, build_dir, 'CMakeCache.txt')):
        raise ValueError(f"{tree}\\{build_dir} is not a configured build dir (pass --build-dir or --configure)")
    configs = [c for c in configs if c in ("Debug", "Release")] or ["Debug"]
    jid = _exec("INSERT INTO builds(agent,tree,configs,target,configure,note,build_dir,created) VALUES(?,?,?,?,?,?,?,?)",
                (agent, tree, json.dumps(configs), target, 1 if configure else 0, note, build_dir, time.time()))
    _event(agent, f"queued build #{jid}: {os.path.basename(tree)} {'+'.join(configs)}{' --target ' + target if target else ''}", "")
    return jid


BASH = config.CFG["bash"]
GPU_LOCK = config.CFG["gpuLockScript"]
# The bundled tools/gpu-lock.ps1 reads its lock folder from here, so the script and the harness agree.
os.environ["HARNESS_LOCK_DIR"] = LOCK_DIR


def submit_cmd(agent, cwd, cmd, gpu=False, note="", project=None):
    """Runs a bash command as a harness child (reaper-proof). gpu=True waits its turn in the FIFO
    gpu.lock queue first, exactly like an agent's own acquire, and releases after."""
    project = project or config.DEFAULT_PROJECT
    if gpu:
        _check_project(project, "GPU jobs")
    cwd = os.path.abspath(cwd)
    if not os.path.isdir(cwd):
        raise ValueError(f"{cwd} is not a directory")
    if not cmd.strip():
        raise ValueError("empty command")
    jid = _exec("INSERT INTO builds(agent,tree,configs,kind,cmd,cwd,gpu,note,created,project) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (agent, cwd, "[]", "cmd", cmd, cwd, 1 if gpu else 0, note, time.time(), project))
    _event(agent, f"queued job #{jid}{' (gpu)' if gpu else ''}: {note or cmd[:60]}", "", project)
    return jid


def _hold(jid, why):
    """Shows why a queued job is held in its step column (harness.py builds / the dashboard)."""
    try:
        _exec("UPDATE builds SET step=? WHERE id=? AND status='queued' AND step<>?", ("held: " + why[:90], jid, "held: " + why[:90]))
    except Exception:
        pass


def _cmd_dispatcher():
    while True:
        try:
            # (10-28) Light jobs start only with measured commit headroom or when nothing runs.
            # (11-25) Heavy jobs (gpu jobs included) go through heavy_admit(): one heavy job at a time, quantified.
            for job in _rows("SELECT * FROM builds WHERE status='queued' AND kind='cmd' ORDER BY id"):
                exw = exclusive_hold(job)
                if exw:
                    _hold(job['id'], exw)
                    continue
                if is_heavy(job):
                    ok, why = heavy_admit(job)
                    if not ok:
                        _hold(job['id'], why)
                        continue          # a held heavy job does not block light jobs behind it
                else:
                    busy = len(_rows("SELECT id FROM builds WHERE status='running'"))
                    if busy and (commit_free_gb() < settings()["minCmdCommitGB"] or cpu_avg() >= settings()["busyCpuPct"]):
                        _hold(job['id'], f"light job: waiting for headroom (cpu {cpu_avg():.0f}%, commit {commit_free_gb():.0f} GB)")
                        break   # FIFO among light jobs
                _exec("UPDATE builds SET status='waiting', step='' WHERE id=?", (job['id'],))
                threading.Thread(target=_run_cmd, args=(job['id'],), daemon=True).start()
                time.sleep(15)    # let the new job's load show up before judging the next
                break
        except Exception:
            pass
        time.sleep(2)


def _free_dead_harness_lock():
    """A gpu.lock held as 'H<job>-<agent>' belongs to a harness job. If that job is no longer
    running or waiting in THIS host (killed, host restarted), nothing will ever release it, and
    the whole FIFO queue stalls behind it -- which happened at the first host restart. Free it."""
    path = os.path.join(LOCK_DIR, 'gpu.lock')
    try:
        holder = open(path, encoding='utf-8', errors='replace').read().split('|')[0].strip()
    except OSError:
        return
    if not holder.startswith('H') or '-' not in holder or not holder[1:holder.index('-')].isdigit():
        return
    jid = int(holder[1:holder.index('-')])
    r = _rows('SELECT status, started FROM builds WHERE id=?', (jid,))
    st = r[0]['status'] if r else None
    if st == 'running' and r[0]['started'] and time.time() - r[0]['started'] < 120:
        return   # (11-26) just flipped to running; its command process is being spawned (10:13 race freed #13711)
    with _lock:
        alive = jid in _procs or jid in _gpu_holding
    if st in ('running', 'waiting') and jid in _gpu_holding:
        return   # (11-25) holding the GPU while a CPU-heavy job finishes: legitimately held
    if st == 'running' and alive:
        return   # the job is running its command and holds the lock legitimately
    if st in ('running', 'waiting') and time.time() - os.path.getmtime(path) < 30:
        return   # just acquired; the job thread is about to flip to running
    # 'waiting' for longer than that means the lock was taken by a ghost acquire, not by this job's
    # own waiter (which is still in the queue behind it): free it, or the job waits on itself forever.
    try:
        os.remove(path)
        _event(COORDINATOR, f'freed gpu.lock left by dead harness job #{jid}', 'fail')
    except OSError:
        pass


def _cancel_watcher():
    """The web server only FLAGS a cancel in the database; the host owns the processes and kills them."""
    while True:
        try:
            with _lock:
                live = dict(_procs)
            for jid, p in live.items():
                if _status(jid) == 'cancelled':
                    _kill(jid, p)
            _free_dead_harness_lock()
        except Exception:
            pass
        time.sleep(2)


# ---- Windows Job Objects: a cancel must end EVERY descendant. `taskkill /T` walks parent pids, so it
# misses a grandchild whose parent already exited (bash -> python -> PXLForge.exe): a cancelled
# capture's exe ran on into the owner's UE slot. A job is created suspended, put in a Job Object
# (which every descendant inherits), then resumed; cancel terminates the whole job.
_K32 = ctypes.WinDLL("kernel32", use_last_error=True)
_K32.CreateJobObjectW.restype = ctypes.c_void_p
_K32.CreateJobObjectW.argtypes = [ctypes.c_void_p, ctypes.c_wchar_p]
_K32.AssignProcessToJobObject.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
_K32.TerminateJobObject.argtypes = [ctypes.c_void_p, ctypes.c_uint]
_K32.CloseHandle.argtypes = [ctypes.c_void_p]
_NT = ctypes.WinDLL("ntdll")
_NT.NtResumeProcess.argtypes = [ctypes.c_void_p]
_jobs = {}   # job id -> Job Object handle
CREATE_SUSPENDED = 0x4


def _spawn(jid, args, **kw):
    kw["creationflags"] = kw.get("creationflags", 0) | getattr(subprocess, "CREATE_NO_WINDOW", 0) | CREATE_SUSPENDED
    p = subprocess.Popen(args, **kw)
    job = _K32.CreateJobObjectW(None, None)
    if job and _K32.AssignProcessToJobObject(job, int(p._handle)):
        _cap_job(job, jid)   # (11-25) hard CPU cap per harness job; (11-26) overlap cap beside a GPU job
        with _lock:
            _jobs[jid] = job
    elif job:
        _K32.CloseHandle(job)
    _NT.NtResumeProcess(int(p._handle))
    with _lock:
        _procs[jid] = p
    return p


def _reap(jid, p):
    rc = p.wait()
    with _lock:
        _procs.pop(jid, None)
        job = _jobs.pop(jid, None)
    if job:
        _K32.CloseHandle(job)
    return rc


def _kill(jid, p):
    with _lock:
        job = _jobs.get(jid)
    if job:
        _K32.TerminateJobObject(job, 1)
    subprocess.run(['taskkill', '/F', '/T', '/PID', str(p.pid)], capture_output=True,
                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


def _popen(jid, args, **kw):
    # A host started with a hidden console and redirected stdout/stderr has an INVALID stdin handle;
    # a job inheriting it breaks any Python child that calls subprocess without stdin= (WinError 6 in
    # GetStdHandle -- run.py did). Give every job a real, empty stdin.
    kw.setdefault("stdin", subprocess.DEVNULL)
    return _reap(jid, _spawn(jid, args, **kw))


def _status(jid):
    return _rows("SELECT status FROM builds WHERE id=?", (jid,))[0]["status"]


def _run_cmd(jid):
    job = _rows("SELECT * FROM builds WHERE id=?", (jid,))[0]
    log = os.path.join(LOG_DIR, f"job-{jid}.log")
    holder = f"H{jid}-{job['agent']}"
    _exec("UPDATE builds SET status='waiting', log=? WHERE id=?", (log, jid))
    rc = -1
    acquired = False
    with open(log, "w", encoding="utf-8", errors="replace") as out:
        try:
            if job["gpu"]:
                out.write(f"===== gpu.lock acquire as {holder}\n")
                out.flush()
                # (11-29) a note starting with '-' was read as a PowerShell parameter: the acquire errored and the
                # body ran WITHOUT the lock (MCPBuilder #14271). Never lead with '-', and never run on a failed acquire.
                what = "job: " + (job["note"] or job["cmd"])[:80] + f" (harness #{jid})"
                arc = _popen(jid, ["powershell", "-ExecutionPolicy", "Bypass", "-File", GPU_LOCK, "acquire", holder, what],
                             stdout=out, stderr=subprocess.STDOUT)
                if _status(jid) == "cancelled":
                    return
                if arc != 0:
                    out.write(f"===== gpu.lock acquire FAILED (exit {arc}): job body NOT run\n")
                    out.flush()
                    _exec("UPDATE builds SET status='fail', exit_code=97, finished=? WHERE id=?", (time.time(), jid))
                    _event(job["agent"], f"job #{jid} fail (exit 97): gpu.lock acquire failed, body not run", "fail", job["project"])
                    return
                acquired = True
                # (11-25) A CPU-heavy job may have started while this one waited for the lock: never overlap.
                t0 = time.time()
                with _lock:
                    _gpu_holding.add(jid)
                while time.time() - t0 < 2700 and _status(jid) != "cancelled":
                    cpu_heavy = [j for j in _rows("SELECT * FROM builds WHERE status='running' AND gpu=0") if is_heavy(j)]
                    if len(cpu_heavy) <= 1:   # (11-26) one CPU-heavy job may run beside the GPU, capped
                        break
                    if time.time() - t0 < 3:
                        out.write(f"===== holding the GPU until CPU-heavy job #{cpu_heavy[0]['id']} ends\n")
                        out.flush()
                    time.sleep(10)
            with _lock:
                _gpu_holding.discard(jid)
            if _status(jid) == "cancelled":
                return
            _exec("UPDATE builds SET status='running', started=?, step='run' WHERE id=?", (time.time(), jid))
            _event(job["agent"], f"started job #{jid}: {job['note'] or job['cmd'][:60]}", "run", job["project"])
            out.write(f"===== run in {job['cwd']}: {job['cmd']}\n")
            out.flush()
            rc = _popen(jid, [BASH, "-lc", job["cmd"]], cwd=job["cwd"], stdout=out, stderr=subprocess.STDOUT,
                        env=dict(os.environ, MSBUILDDISABLENODEREUSE="1"))
            out.write(f"===== exit {rc}\n")
        finally:
            if acquired:
                subprocess.run(["powershell", "-ExecutionPolicy", "Bypass", "-File", GPU_LOCK, "release", holder],
                               capture_output=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    if _status(jid) == "cancelled":
        _event(job["agent"], f"job #{jid} cancelled", "fail", job["project"])
        return
    final = "ok" if rc == 0 else "fail"
    _exec("UPDATE builds SET status=?, exit_code=?, finished=? WHERE id=?", (final, rc, time.time(), jid))
    _event(job["agent"], f"job #{jid} {final} (exit {rc}): {job['note'] or job['cmd'][:60]}", final, job["project"])


def get(jid):
    r = _rows("SELECT * FROM builds WHERE id=?", (jid,))
    if not r:
        return None
    job = r[0]
    job["position"] = _position(job)
    job["logTail"] = _tail(job["log"])
    return job


def listing(limit=40, project=None):
    if project:
        jobs = _rows("SELECT * FROM builds WHERE project=? ORDER BY id DESC LIMIT ?", (project, limit))
    else:
        jobs = _rows("SELECT * FROM builds ORDER BY id DESC LIMIT ?", (limit,))
    for j in jobs:
        j["position"] = _position(j)
    return jobs


def cancel(jid):
    """Flags the job; the host's cancel watcher kills its process tree within ~2 s."""
    _exec("UPDATE builds SET status='cancelled', finished=? WHERE id=? AND status IN ('queued','running','waiting')",
          (time.time(), jid))


def _position(job):
    if job["status"] != "queued":
        return 0
    return len(_rows("SELECT id FROM builds WHERE status='queued' AND kind='build' AND id<=?", (job["id"],)))


def _tail(path, n=40):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return ""


def _event(agent, text, status, project=None):
    if _on_event:
        try:
            _on_event(agent, "build", text, status, project or config.DEFAULT_PROJECT)
        except Exception:
            pass


class _MEM(ctypes.Structure):
    _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]


def commit_free_gb():
    m = _MEM()
    m.dwLength = ctypes.sizeof(_MEM)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
    return m.ullAvailPageFile / 1024 ** 3


def _take_slot(job):
    """Atomically create a free build.N.lock, exactly as build-lock.ps1 would. Returns its name."""
    os.makedirs(LOCK_DIR, exist_ok=True)
    for n in range(1, settings()["buildLockSlots"] + 1):
        path = os.path.join(LOCK_DIR, f"build.{n}.lock")
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            continue
        os.write(fd, f"Harness:{job['agent']} | build #{job['id']} {os.path.basename(job['tree'])} | "
                     f"{time.strftime('%Y-%m-%dT%H:%M:%S')}".encode())
        os.close(fd)
        return path
    return ""


def _release_slot(path):
    try:
        os.remove(path)
    except OSError:
        pass


def _run(job, slot):
    jid = job["id"]
    log = os.path.join(LOG_DIR, f"build-{jid}.log")
    _exec("UPDATE builds SET status='running', started=?, slot=?, log=? WHERE id=?",
          (time.time(), os.path.basename(slot), log, jid))
    _event(job["agent"], f"started build #{jid}: {os.path.basename(job['tree'])}", "run", job["project"])
    env = dict(os.environ, MSBUILDDISABLENODEREUSE="1")
    par = str(settings()["buildParallel"])
    steps = []
    if job["configure"]:
        steps.append(("configure", ["cmake", "-S", ".", "-B", job["build_dir"] or "build"]))
    for cfg in json.loads(job["configs"]):
        cmd = ["cmake", "--build", job["build_dir"] or "build", "--config", cfg, "--parallel", par]
        if job["target"]:
            cmd += ["--target", job["target"]]
        steps.append((cfg, cmd))
    rc = 0
    with open(log, "w", encoding="utf-8", errors="replace") as out:
        for name, cmd in steps:
            _exec("UPDATE builds SET step=? WHERE id=?", (name, jid))
            out.write(f"\n===== {name}: {' '.join(cmd)}\n")
            out.flush()
            p = _spawn(jid, cmd, cwd=job["tree"], env=env, stdout=out, stderr=subprocess.STDOUT,
                       stdin=subprocess.DEVNULL)
            rc = _reap(jid, p)
            out.write(f"===== {name}: exit {rc}\n")
            if rc != 0:
                break
    _release_slot(slot)
    status = _rows("SELECT status FROM builds WHERE id=?", (jid,))[0]["status"]
    if status == "cancelled":
        _event(job["agent"], f"build #{jid} cancelled", "fail", job["project"])
        return
    final = "ok" if rc == 0 else "fail"
    _exec("UPDATE builds SET status=?, exit_code=?, finished=? WHERE id=?", (final, rc, time.time(), jid))
    dur = time.time() - _rows("SELECT started FROM builds WHERE id=?", (jid,))[0]["started"]
    _event(job["agent"], f"build #{jid} {final} (exit {rc}, {dur / 60:.1f} min): {os.path.basename(job['tree'])}", final, job["project"])


def _worker():
    while True:
        try:
            s = settings()
            busy = len(_rows("SELECT id FROM builds WHERE status='running' AND kind='build'"))
            # (12-03) the oldest build NOT held by its agent's scratch quota: a held build must not stall the others
            nxt = []
            for b in _rows("SELECT * FROM builds WHERE status='queued' AND kind='build' ORDER BY id"):
                why = quota_hold(b, s)
                if not why:
                    nxt = [b]
                    break
                _hold(b["id"], why)
            # Second (or later) concurrent build only with measured headroom; the first always may start.
            cmds = len(_rows("SELECT id FROM builds WHERE status='running' AND kind='cmd' AND gpu=0"))
            free = commit_free_gb()
            # first build: free machine, or the lighter cmd headroom when checks/tests run beside it
            room = (busy == 0 and (cmds == 0 or free >= s["minCmdCommitGB"])) or free >= s["minCommitGB"]
            if nxt and busy < s["buildWorkers"] and room:
                ok, why = heavy_admit(nxt[0])      # (11-25) one heavy job at a time, quantified
                if not ok:
                    _hold(nxt[0]["id"], why)
                    time.sleep(3)
                    continue
                _exec("UPDATE builds SET step='' WHERE id=?", (nxt[0]["id"],))
                slot = _take_slot(nxt[0])
                if slot:
                    threading.Thread(target=_run, args=(nxt[0], slot), daemon=True).start()
                    time.sleep(20)   # let the new build's memory show up before judging room for another
                    continue
        except Exception:
            pass
        time.sleep(3)
