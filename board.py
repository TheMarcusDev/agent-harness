"""Board ("trello light", owner 12-05): tickets per project, one column per agent plus Owner and To assign,
each column split into WIP / Backlog / Delivered. Agents use `harness.py board ...`, the owner the dashboard's
Board tab; both go through /api/board*. Every change is logged in `ticket_events` (who, what, when).

Pure functions over an open sqlite connection: server.py holds the lock and the connection.
"""
import json
import time

import config

SECTIONS = ("WIP", "Backlog", "Delivered")
TO_ASSIGN, OWNER = "ToAssign", "Owner"
PRIORITIES = (1, 2, 3)          # P1 highest

# The schema is a column list, so a migration is "add what is missing" (as builds.add_project_columns does):
# an older harness.db gains the tables and any column added later, idempotently, at every server start.
TICKET_COLUMNS = (
    ("project", f"TEXT DEFAULT '{config.DEFAULT_PROJECT}'"),
    ("notes", "TEXT DEFAULT ''"),
    ("priority", "INTEGER DEFAULT 2"),
    ("assignee", f"TEXT DEFAULT '{TO_ASSIGN}'"),
    ("section", "TEXT DEFAULT 'Backlog'"),
    ("position", "REAL DEFAULT 0"),
    ("link", "TEXT DEFAULT ''"),
    ("created_by", "TEXT DEFAULT ''"),
    ("created", "REAL"),
    ("updated", "REAL"),
    ("delivered", "REAL"),
)
EVENT_COLUMNS = (
    ("project", f"TEXT DEFAULT '{config.DEFAULT_PROJECT}'"),
    ("t", "REAL"),
    ("who", "TEXT DEFAULT ''"),
    ("action", "TEXT DEFAULT ''"),     # create | move | edit | delete
    ("detail", "TEXT DEFAULT '{}'"),   # JSON
)


def _add_columns(c, table, columns):
    have = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
    for col, decl in columns:
        if col not in have:
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")


def init_db(c):
    c.execute("CREATE TABLE IF NOT EXISTS tickets(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS ticket_events(id INTEGER PRIMARY KEY AUTOINCREMENT, ticket_id INTEGER NOT NULL)")
    _add_columns(c, "tickets", TICKET_COLUMNS)
    _add_columns(c, "ticket_events", EVENT_COLUMNS)
    c.execute("CREATE INDEX IF NOT EXISTS tickets_project ON tickets(project, assignee, section)")
    c.execute("CREATE INDEX IF NOT EXISTS ticket_events_ticket ON ticket_events(ticket_id, t)")


# ---------------------------------------------------------------- normalisation (CLI and UI spell things loosely)

def norm_section(s):
    for name in SECTIONS:
        if str(s or "").strip().lower() == name.lower():
            return name
    raise ValueError(f"section: one of {', '.join(SECTIONS)}")


def norm_priority(p):
    s = str(p if p is not None else "").strip().upper().lstrip("P")
    if s.isdigit() and int(s) in PRIORITIES:
        return int(s)
    raise ValueError("priority: P1, P2 or P3")


def norm_agent(a, known=()):
    """ToAssign | Owner | an agent name (canonical spelling). `known` = the project's agent names; when it is
    empty (agent host down) any name is accepted rather than refusing work."""
    s = str(a or "").strip()
    key = s.lower().replace(" ", "").replace("_", "").replace("-", "")
    if key in ("", "toassign", "assign", "unassigned"):
        return TO_ASSIGN
    if key in ("owner", "you", str(config.CFG.get("ownerName", "")).lower()):
        return OWNER
    for k in known:
        if k.lower() == s.lower():
            return k
    if known:
        raise ValueError(f"agent: {s} is not an agent of this project (Owner, ToAssign, {', '.join(sorted(known))})")
    return s


# ---------------------------------------------------------------- reads

def _ticket(r):
    t = dict(r)
    t["agent"] = t.pop("assignee")
    t["p"] = f"P{t['priority']}"
    return t


def get(c, tid, with_events=True):
    r = c.execute("SELECT * FROM tickets WHERE id=?", (int(tid),)).fetchone()
    if not r:
        return None
    t = _ticket(r)
    if with_events:
        t["events"] = [dict(e, detail=json.loads(e["detail"] or "{}"))
                       for e in c.execute("SELECT * FROM ticket_events WHERE ticket_id=? ORDER BY t, id", (t["id"],))]
    return t


def listing(c, project, agent=None, section=None):
    sql, args = "SELECT * FROM tickets WHERE project=?", [project]
    if agent:
        sql += " AND assignee=?"
        args.append(agent)
    if section:
        sql += " AND section=?"
        args.append(section)
    # Delivered: newest first; WIP/Backlog: the order the owner dragged them into
    sql += " ORDER BY assignee, section, CASE WHEN section='Delivered' THEN -delivered ELSE position END, id"
    return [_ticket(r) for r in c.execute(sql, args)]


def columns(project, agent_cards, tickets):
    """To assign, Owner, then the project's agents (lead first, then by name; disabled ones flagged so the UI dims
    them), then anyone who still holds tickets but is no longer an agent (removed), so no ticket is ever hidden."""
    lead = project.get("lead") or config.CFG.get("coordinator", "")
    cols = [{"name": TO_ASSIGN, "label": "To assign", "kind": "assign", "enabled": True},
            {"name": OWNER, "label": "Owner", "kind": "owner", "enabled": True}]
    seen = {TO_ASSIGN, OWNER}
    cards = sorted(agent_cards, key=lambda a: (a.get("name") != lead, str(a.get("name", "")).lower()))
    if lead and not any(a.get("name") == lead for a in cards):
        cards.insert(0, {"name": lead, "enabled": True})
    for a in cards:
        n = a.get("name")
        if n and n not in seen:
            seen.add(n)
            cols.append({"name": n, "label": n, "kind": "agent", "enabled": a.get("enabled", True) is not False,
                         "color": a.get("color") or config.CFG.get("agentColors", {}).get(n, "")})
    for t in tickets:
        if t["agent"] not in seen:
            seen.add(t["agent"])
            cols.append({"name": t["agent"], "label": t["agent"], "kind": "agent", "enabled": False, "gone": True,
                         "color": config.CFG.get("agentColors", {}).get(t["agent"], "")})
    return cols


# ---------------------------------------------------------------- writes

def _log(c, tid, project, who, action, detail):
    c.execute("INSERT INTO ticket_events(ticket_id,project,t,who,action,detail) VALUES(?,?,?,?,?,?)",
              (tid, project, time.time(), who or "?", action, json.dumps(detail)))


def _place(c, tid, project, agent, section, index):
    """Puts ticket `tid` at `index` (None = the end) of its destination list and renumbers that list 0..n."""
    ids = [r[0] for r in c.execute("SELECT id FROM tickets WHERE project=? AND assignee=? AND section=? AND id<>? "
                                   "ORDER BY position, id", (project, agent, section, tid))]
    i = len(ids) if index is None else max(0, min(len(ids), int(index)))
    ids.insert(i, tid)
    c.executemany("UPDATE tickets SET position=? WHERE id=?", [(n, x) for n, x in enumerate(ids)])


def create(c, project, b, who, known=()):
    title = str(b.get("title") or "").strip()
    if not title:
        raise ValueError("title required")
    agent = norm_agent(b.get("agent", b.get("assignee")), known)
    section = norm_section(b.get("section") or "Backlog")
    prio = norm_priority(b.get("priority") or 2)
    now = time.time()
    cur = c.execute("INSERT INTO tickets(title,project,notes,priority,assignee,section,link,created_by,created,updated,delivered) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    (title[:300], project, str(b.get("notes") or ""), prio, agent, section, str(b.get("link") or ""),
                     who or "?", now, now, now if section == "Delivered" else None))
    tid = cur.lastrowid
    _place(c, tid, project, agent, section, b.get("index"))
    _log(c, tid, project, who, "create", {"agent": agent, "section": section, "priority": prio, "title": title[:300]})
    return get(c, tid)


def move(c, tid, b, who, known=()):
    t = get(c, tid, with_events=False)
    if not t:
        raise LookupError(f"no ticket #{tid}")
    agent = norm_agent(b["agent"], known) if b.get("agent") not in (None, "") else t["agent"]
    section = norm_section(b["section"]) if b.get("section") else t["section"]
    now = time.time()
    delivered = (t["delivered"] or now) if section == "Delivered" else None
    c.execute("UPDATE tickets SET assignee=?, section=?, updated=?, delivered=? WHERE id=?",
              (agent, section, now, delivered, t["id"]))
    _place(c, t["id"], t["project"], agent, section, b.get("index"))
    if (agent, section) != (t["agent"], t["section"]):
        _log(c, t["id"], t["project"], who, "move", {"from": {"agent": t["agent"], "section": t["section"]},
                                                     "to": {"agent": agent, "section": section}})
    return get(c, t["id"])


def edit(c, tid, b, who):
    t = get(c, tid, with_events=False)
    if not t:
        raise LookupError(f"no ticket #{tid}")
    new = {}
    if b.get("title") is not None:
        new["title"] = str(b["title"]).strip()[:300]
        if not new["title"]:
            raise ValueError("title cannot be empty")
    for k in ("notes", "link"):
        if b.get(k) is not None:
            new[k] = str(b[k])
    if b.get("priority") not in (None, ""):
        new["priority"] = norm_priority(b["priority"])
    changed = {k: [t[k], v] for k, v in new.items() if t[k] != v}
    if changed:
        c.execute(f"UPDATE tickets SET {', '.join(k + '=?' for k in changed)}, updated=? WHERE id=?",
                  [v[1] for v in changed.values()] + [time.time(), t["id"]])
        # notes can be long: the history records that they changed, not both copies
        _log(c, t["id"], t["project"], who, "edit",
             {k: (["...", "..."] if k == "notes" else v) for k, v in changed.items()})
    return get(c, t["id"])


def delete(c, tid, who):
    t = get(c, tid, with_events=False)
    if not t:
        raise LookupError(f"no ticket #{tid}")
    c.execute("DELETE FROM tickets WHERE id=?", (t["id"],))
    # the events stay: the log answers "where did ticket #N go"
    _log(c, t["id"], t["project"], who, "delete", {"title": t["title"], "agent": t["agent"], "section": t["section"]})
    return {"ok": True, "id": t["id"]}
