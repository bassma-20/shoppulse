"""Persistance de l'etat (runs, instances de taches, evenements, pause, heartbeat) dans une base SQL."""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import create_engine, text

from . import config

DDL = [
    "CREATE TABLE IF NOT EXISTS shopflow_dag_runs (run_id TEXT PRIMARY KEY, dag_id TEXT NOT NULL, logical_key TEXT, "
    "params TEXT, state TEXT, triggered_by TEXT, attempts INTEGER, started_at TEXT, finished_at TEXT)",
    "CREATE TABLE IF NOT EXISTS shopflow_task_instances (run_id TEXT NOT NULL, task_id TEXT NOT NULL, state TEXT, "
    "attempt INTEGER, started_at TEXT, finished_at TEXT, duration_s DOUBLE PRECISION, result TEXT, error TEXT, "
    "PRIMARY KEY (run_id, task_id))",
    "CREATE TABLE IF NOT EXISTS shopflow_events (event_id TEXT PRIMARY KEY, ts TEXT, run_id TEXT, task_id TEXT, level TEXT, message TEXT)",
    "CREATE TABLE IF NOT EXISTS shopflow_dags (dag_id TEXT PRIMARY KEY, paused INTEGER)",
    "CREATE TABLE IF NOT EXISTS shopflow_heartbeat (name TEXT PRIMARY KEY, ts TEXT)",
]


def now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")


class StateStore:
    def __init__(self, url: str | None = None):
        self.url = url or config.db_url()
        kw: dict = {"future": True, "pool_pre_ping": True}
        if self.url.startswith("sqlite"):
            kw["connect_args"] = {"timeout": 30, "check_same_thread": False}
        self.engine = create_engine(self.url, **kw)
        self._ready = False

    def ensure_schema(self) -> None:
        if self._ready:
            return
        with self.engine.begin() as c:
            for stmt in DDL:
                c.execute(text(stmt))
        self._ready = True

    # ---- primitives
    def _upsert(self, table: str, keys: list[str], row: dict) -> None:
        cols = list(row)
        upd = [c for c in cols if c not in keys]
        sql = (f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)}) "
               f"ON CONFLICT ({', '.join(keys)}) DO UPDATE SET " + ", ".join(f"{c} = excluded.{c}" for c in upd))
        with self.engine.begin() as c:
            c.execute(text(sql), row)

    def _all(self, sql: str, **p) -> list[dict]:
        with self.engine.connect() as c:
            return [dict(r) for r in c.execute(text(sql), p).mappings().all()]

    # ---- runs
    def get_run(self, run_id: str) -> dict | None:
        r = self._all("SELECT * FROM shopflow_dag_runs WHERE run_id = :r", r=run_id)
        return r[0] if r else None

    def upsert_run(self, **row) -> None:
        full = {"logical_key": None, "params": None, "state": None, "triggered_by": None, "attempts": None,
                "started_at": None, "finished_at": None, **row}
        self._upsert("shopflow_dag_runs", ["run_id"], full)

    def list_runs(self, dag_id: str | None = None, limit: int = 50) -> list[dict]:
        if dag_id:
            return self._all("SELECT * FROM shopflow_dag_runs WHERE dag_id = :d ORDER BY started_at DESC LIMIT :n", d=dag_id, n=limit)
        return self._all("SELECT * FROM shopflow_dag_runs ORDER BY started_at DESC LIMIT :n", n=limit)

    # ---- instances de taches
    def get_ti(self, run_id: str, task_id: str) -> dict | None:
        r = self._all("SELECT * FROM shopflow_task_instances WHERE run_id = :r AND task_id = :t", r=run_id, t=task_id)
        return r[0] if r else None

    def list_tis(self, run_id: str) -> list[dict]:
        return self._all("SELECT * FROM shopflow_task_instances WHERE run_id = :r ORDER BY started_at", r=run_id)

    def upsert_ti(self, run_id: str, task_id: str, **row) -> None:
        prev = self.get_ti(run_id, task_id) or {}
        full = {"state": None, "attempt": 0, "started_at": None, "finished_at": None, "duration_s": None,
                "result": None, "error": None}
        full.update({k: prev.get(k) for k in full if k in prev})
        full.update(row)
        self._upsert("shopflow_task_instances", ["run_id", "task_id"], {"run_id": run_id, "task_id": task_id, **full})

    # ---- evenements
    def add_event(self, level: str, message: str, run_id: str | None = None, task_id: str | None = None) -> None:
        self._upsert("shopflow_events", ["event_id"], {"event_id": uuid.uuid4().hex, "ts": now(), "run_id": run_id,
                                                        "task_id": task_id, "level": level, "message": str(message)[:1000]})

    def list_events(self, run_id: str | None = None, limit: int = 300) -> list[dict]:
        if run_id:
            return self._all("SELECT * FROM shopflow_events WHERE run_id = :r ORDER BY ts DESC LIMIT :n", r=run_id, n=limit)
        return self._all("SELECT * FROM shopflow_events ORDER BY ts DESC LIMIT :n", n=limit)

    # ---- pause / heartbeat
    def is_paused(self, dag_id: str) -> bool:
        r = self._all("SELECT paused FROM shopflow_dags WHERE dag_id = :d", d=dag_id)
        return bool(r and r[0]["paused"])

    def set_paused(self, dag_id: str, paused: bool) -> None:
        self._upsert("shopflow_dags", ["dag_id"], {"dag_id": dag_id, "paused": int(paused)})

    def beat(self, name: str = "scheduler") -> None:
        self._upsert("shopflow_heartbeat", ["name"], {"name": name, "ts": now()})

    def last_beat(self, name: str = "scheduler") -> datetime | None:
        r = self._all("SELECT ts FROM shopflow_heartbeat WHERE name = :n", n=name)
        return datetime.strptime(r[0]["ts"], "%Y-%m-%d %H:%M:%S.%f") if r else None


_STORES: dict[str, StateStore] = {}


def get_store(url: str | None = None) -> StateStore:
    u = url or config.db_url()
    if u not in _STORES:
        _STORES[u] = StateStore(u)
    _STORES[u].ensure_schema()
    return _STORES[u]
