"""Facade du pipeline batch : delegue l'ordonnancement a ShopFlow (shopflow/)."""
from __future__ import annotations

from shopflow import Engine, backfill as flow_backfill, get_store

from . import settings
from .dags import batch_dag

_MAP = {"success": "COMPLETE", "skipped": "SKIPPED", "failed": "FAILED"}


class PipelineFailed(RuntimeError):
    def __init__(self, message: str, result: dict):
        super().__init__(message)
        self.result = result


def engine() -> Engine:
    return Engine(get_store())


def run_id_for(start: str, end: str, tag: str = "") -> str:
    return f"{batch_dag.dag_id}__{start}_{end}" + (f"_{tag}" if tag else "")


def run_batch(start: str | None = None, end: str | None = None, *, force: bool = False, tag: str = "",
              only: list[str] | None = None) -> dict:
    """Execute le DAG batch sur [start, end]. Leve PipelineFailed si une tache echoue (le run peut etre repris)."""
    start, end = start or settings.DEFAULT_START, end or settings.DEFAULT_END
    key = f"{start}_{end}" + (f"_{tag}" if tag else "")
    res = engine().run(batch_dag, {"start": start, "end": end, "tag": tag}, key, force=force, only=only)
    out = {"run_key": res["run_id"], "status": _MAP[res["state"]] if res["state"] in _MAP else res["state"], "tasks": res["tasks"]}
    if res["state"] == "failed":
        errs = [f"{r['task_id']}: {r['error']}" for r in get_store().list_tis(res["run_id"]) if r["state"] == "failed"]
        raise PipelineFailed("; ".join(errs) or "echec", out)
    return out


def backfill(start: str, end: str, *, force: bool = False, stop_on_error: bool = False, tag: str = "") -> list[dict]:
    res = flow_backfill(engine(), batch_dag, start, end, force=force, stop_on_error=stop_on_error, tag=tag)
    return [{"window": r["window"], "status": _MAP.get(r["state"], r["state"]), "run_key": r["run_id"]} for r in res]


def run_info(start: str, end: str, tag: str = "") -> dict | None:
    return get_store().get_run(run_id_for(start, end, tag))


def task_info(start: str, end: str, task: str, tag: str = "") -> dict | None:
    return get_store().get_ti(run_id_for(start, end, tag), task)
