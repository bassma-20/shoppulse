"""Supervision metier : evenements, qualite des donnees, watermarks.

(Le suivi des runs/taches est assure par l'orchestrateur ShopFlow : tables shopflow_*.)
"""
from __future__ import annotations

import uuid

import pandas as pd
from sqlalchemy import text

from .db import get_engine, now_iso, upsert_df
from .logger import get_logger

_log = get_logger("ops")
WATERMARK_DEFAULT = "1970-01-01 00:00:00"


def _one(sql: str, params: dict) -> dict | None:
    with get_engine().connect() as c:
        row = c.execute(text(sql), params).mappings().first()
        return dict(row) if row else None


def log_event(level: str, component: str, message: str, run_key: str | None = None,
              task: str | None = None) -> None:
    """Ecrit dans le fichier de log ET dans ops_events (affiche par le dashboard). Ne casse jamais le pipeline."""
    getattr(_log, level.lower(), _log.info)("[%s] %s", component, message)
    try:
        upsert_df(get_engine(), "ops_events", pd.DataFrame([{
            "event_id": uuid.uuid4().hex, "ts": now_iso(), "level": level.upper(), "component": component,
            "run_key": run_key, "task": task, "message": str(message)[:1000]}]),
            ["event_id"], add_loaded_at=False)
    except Exception as exc:  # pragma: no cover
        _log.debug("ops_events indisponible : %s", exc)


# ---------------------------------------------------------------- qualite
def record_dq(run_key: str, report: dict) -> None:
    upsert_df(get_engine(), "ops_dq_results", pd.DataFrame([{
        "run_key": run_key, "dataset": report["dataset"], "rows_in": report["rows_in"],
        "rows_valid": report["rows_valid"], "rows_rejected": report["rows_rejected"]}]),
        ["run_key", "dataset"])


# ---------------------------------------------------------------- watermark (extraction incrementale SQL)
def get_watermark(source: str) -> str:
    row = _one("SELECT watermark FROM ops_watermarks WHERE source = :s", {"s": source})
    return row["watermark"] if row else WATERMARK_DEFAULT


def set_watermark(source: str, value: str) -> None:
    upsert_df(get_engine(), "ops_watermarks", pd.DataFrame([{"source": source, "watermark": value}]), ["source"])
