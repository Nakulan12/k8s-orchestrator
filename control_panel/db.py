import json
import os
import sqlite3
import time
from typing import Any, Dict, List, Optional

_default_db = os.path.join(os.getenv("TEMP", "/tmp"), "carbon_orchestrator.db")
DB_PATH = os.getenv("ORCH_DB_PATH", _default_db)
os.makedirs(os.path.dirname(os.path.abspath(DB_PATH)), exist_ok=True)


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS experiments (
                id TEXT PRIMARY KEY,
                scenario TEXT NOT NULL,
                state TEXT NOT NULL,
                started_at REAL NOT NULL,
                ended_at REAL,
                configured_users INTEGER DEFAULT 0,
                summary_json TEXT DEFAULT '{}',
                notes TEXT DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS telemetry (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                experiment_id TEXT,
                ts REAL NOT NULL,
                service TEXT NOT NULL,
                rps REAL DEFAULT 0,
                ok_count INTEGER DEFAULT 0,
                err_count INTEGER DEFAULT 0,
                avg_ms REAL DEFAULT 0,
                p95_ms REAL DEFAULT 0,
                replicas INTEGER DEFAULT 0,
                ready_replicas INTEGER DEFAULT 0,
                cpu_m REAL DEFAULT 0,
                mem_mib REAL DEFAULT 0,
                carbon_intensity REAL DEFAULT 0,
                carbon_source TEXT DEFAULT '',
                power_w REAL DEFAULT 0,
                emissions_gco2_hr REAL DEFAULT 0,
                accumulated_gco2 REAL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                experiment_id TEXT,
                ts REAL NOT NULL,
                stage TEXT NOT NULL,
                observation TEXT NOT NULL,
                reasoning TEXT NOT NULL,
                action TEXT NOT NULL,
                prev_replicas INTEGER,
                desired_replicas INTEGER,
                ready_replicas INTEGER,
                status TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                experiment_id TEXT,
                ts REAL NOT NULL,
                category TEXT NOT NULL,
                resource TEXT NOT NULL,
                status TEXT NOT NULL,
                message TEXT NOT NULL
            );
            """
        )


def start_experiment(exp_id: str, scenario: str, configured_users: int = 0) -> None:
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO experiments (id, scenario, state, started_at, configured_users) VALUES (?, ?, ?, ?, ?)",
            (exp_id, scenario, "Running", time.time(), configured_users),
        )


def update_experiment_state(
    exp_id: str,
    state: str,
    summary: Optional[Dict[str, Any]] = None,
    ended: bool = False,
) -> None:
    with get_conn() as conn:
        if ended:
            conn.execute(
                "UPDATE experiments SET state=?, ended_at=?, summary_json=? WHERE id=?",
                (state, time.time(), json.dumps(summary or {}), exp_id),
            )
        else:
            conn.execute(
                "UPDATE experiments SET state=?, summary_json=? WHERE id=?",
                (state, json.dumps(summary or {}), exp_id),
            )


def record_event(
    category: str,
    message: str,
    status: str = "info",
    resource: str = "system",
    experiment_id: Optional[str] = None,
) -> Dict[str, Any]:
    ts = time.time()
    with get_conn() as conn:
        cur = conn.execute(
            "INSERT INTO events (experiment_id, ts, category, resource, status, message) VALUES (?, ?, ?, ?, ?, ?)",
            (experiment_id, ts, category, resource, status, message),
        )
        return {
            "id": cur.lastrowid,
            "experiment_id": experiment_id,
            "ts": ts,
            "category": category,
            "resource": resource,
            "status": status,
            "message": message,
        }


def record_decision(
    stage: str,
    observation: str,
    reasoning: str,
    action: str,
    prev_replicas: Optional[int],
    desired_replicas: Optional[int],
    ready_replicas: Optional[int],
    status: str,
    experiment_id: Optional[str] = None,
) -> Dict[str, Any]:
    ts = time.time()
    with get_conn() as conn:
        cur = conn.execute(
            """INSERT INTO decisions
               (experiment_id, ts, stage, observation, reasoning, action, prev_replicas, desired_replicas, ready_replicas, status)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                experiment_id,
                ts,
                stage,
                observation,
                reasoning,
                action,
                prev_replicas,
                desired_replicas,
                ready_replicas,
                status,
            ),
        )
        return {
            "id": cur.lastrowid,
            "experiment_id": experiment_id,
            "ts": ts,
            "stage": stage,
            "observation": observation,
            "reasoning": reasoning,
            "action": action,
            "prev_replicas": prev_replicas,
            "desired_replicas": desired_replicas,
            "ready_replicas": ready_replicas,
            "status": status,
        }


def record_telemetry(row: Dict[str, Any]) -> None:
    with get_conn() as conn:
        conn.execute(
            """INSERT INTO telemetry
               (experiment_id, ts, service, rps, ok_count, err_count, avg_ms, p95_ms,
                replicas, ready_replicas, cpu_m, mem_mib, carbon_intensity, carbon_source,
                power_w, emissions_gco2_hr, accumulated_gco2)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                row.get("experiment_id"),
                row.get("ts", time.time()),
                row["service"],
                row.get("rps", 0.0),
                row.get("ok_count", 0),
                row.get("err_count", 0),
                row.get("avg_ms", 0.0),
                row.get("p95_ms", 0.0),
                row.get("replicas", 0),
                row.get("ready_replicas", 0),
                row.get("cpu_m", 0.0),
                row.get("mem_mib", 0.0),
                row.get("carbon_intensity", 0.0),
                row.get("carbon_source", ""),
                row.get("power_w", 0.0),
                row.get("emissions_gco2_hr", 0.0),
                row.get("accumulated_gco2", 0.0),
            ),
        )


def list_experiments(limit: int = 50) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM experiments ORDER BY started_at DESC LIMIT ?", (limit,)
        ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        try:
            d["summary"] = json.loads(d.get("summary_json") or "{}")
        except Exception:
            d["summary"] = {}
        out.append(d)
    return out


def list_decisions(limit: int = 100) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM decisions ORDER BY ts DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def list_events(limit: int = 100) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM events ORDER BY ts DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def get_experiment_telemetry(exp_id: str) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM telemetry WHERE experiment_id=? ORDER BY ts ASC", (exp_id,)
        ).fetchall()
    return [dict(r) for r in rows]
