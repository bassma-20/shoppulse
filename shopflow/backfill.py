"""Backfill : rejoue un DAG partitionne sur une periode historique, une partition (jour/mois) a la fois."""
from __future__ import annotations

from .dag import DAG
from .engine import Engine


def backfill(engine: Engine, dag: DAG, start: str, end: str, *, force: bool = False, stop_on_error: bool = False,
             extra_params: dict | None = None, tag: str = "") -> list[dict]:
    """Pour chaque partition : run idempotent (partition deja 'success' -> skipped ; echec -> reprise)."""
    results = []
    for part in dag.partitions(start, end):
        params = {**(extra_params or {}), **part, **({"tag": tag} if tag else {})}
        key = f"{part['start']}_{part['end']}" + (f"_{tag}" if tag else "")
        try:
            res = engine.run(dag, params, key, force=force, trigger="backfill")
        except Exception as exc:  # noqa: BLE001
            res = {"run_id": f"{dag.dag_id}__{key}", "state": "failed", "tasks": {}, "error": str(exc)}
        results.append({"window": (part["start"], part["end"]), **res})
        if stop_on_error and res["state"] == "failed":
            break
    engine._event("INFO", f"backfill {dag.dag_id} {start}->{end} : " + ", ".join(f"{r['window'][0][:7]}={r['state']}" for r in results))
    return results
