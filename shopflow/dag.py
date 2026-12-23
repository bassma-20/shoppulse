"""Definition des DAG : taches, dependances (>>), tri topologique, detection de cycles, partitions."""
from __future__ import annotations

import calendar
import importlib
import math
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Callable

from .errors import CycleError, DagNotFound

_REGISTRY: dict[str, "DAG"] = {}


@dataclass
class FlowContext:
    """Objet passe a chaque tache : identite du run, parametres de la partition, numero de tentative."""
    dag_id: str
    run_id: str
    task_id: str
    logical_key: str
    params: dict
    attempt: int = 1
    force: bool = False


@dataclass
class TaskDef:
    task_id: str
    fn: Callable[[FlowContext], object]
    retries: int = 0
    retry_delay: float = 1.0
    retry_backoff: float = 2.0
    timeout: float | None = None
    upstream: set = field(default_factory=set)
    downstream: set = field(default_factory=set)


class TaskRef:
    """Reference a une tache : permet l'ecriture  a >> [b, c] >> d."""

    def __init__(self, dag: "DAG", task_id: str):
        self.dag, self.task_id = dag, task_id

    def __rshift__(self, other):
        for o in (other if isinstance(other, (list, tuple)) else [other]):
            self.dag.set_dependency(self.task_id, o.task_id)
        return other

    def __rrshift__(self, other):          # [a, b] >> self
        for o in (other if isinstance(other, (list, tuple)) else [other]):
            self.dag.set_dependency(o.task_id, self.task_id)
        return self


class DAG:
    def __init__(self, dag_id: str, *, schedule: str | None = None, partition: str = "none", description: str = "",
                 max_parallel: int = 4, max_active_runs: int = 1, tags: tuple = ()):
        
        if not isinstance(dag_id, str) or not dag_id.strip():
            raise ValueError("dag_id doit etre une chaine non vide")

        if partition not in ("none", "day", "month"):
            raise ValueError("partition doit valoir 'none', 'day' ou 'month'")

        # Validation des parametres du DAG
        if not isinstance(max_parallel, int) or isinstance(max_parallel, bool) or max_parallel < 1:
            raise ValueError("max_parallel doit etre un entier superieur ou egal a 1")

        if not isinstance(max_active_runs, int) or isinstance(max_active_runs, bool) or max_active_runs < 1:
            raise ValueError("max_active_runs doit etre un entier superieur ou egal a 1")

        # Affectation des valeurs apres validation
        self.dag_id, self.schedule, self.partition = dag_id, schedule, partition
        self.description, self.max_parallel, self.max_active_runs, self.tags = description, max_parallel, max_active_runs, tags
        self.tasks: dict[str, TaskDef] = {}

        _REGISTRY[dag_id] = self


    # ---- construction
    def task(self, task_id=None, fn=None, *, retries: int = 0, retry_delay: float = 1.0, retry_backoff: float = 2.0,
             timeout: float | None = None):
        """Utilisable en decorateur (@dag.task(retries=2)) ou directement (dag.task('id', fn=f))."""

        # Validation des parametres de la tache

        if not isinstance(retries, int) or isinstance(retries, bool) or retries < 0:
            raise ValueError("retries doit etre un entier positif ou nul")

        if (not isinstance(retry_delay, (int, float))
                or isinstance(retry_delay, bool)
                or not math.isfinite(retry_delay)
                or retry_delay < 0):
            raise ValueError("retry_delay doit etre un nombre positif ou nul")

        if (not isinstance(retry_backoff, (int, float))
                or isinstance(retry_backoff, bool)
                or not math.isfinite(retry_backoff)
                or retry_backoff < 1):
            raise ValueError("retry_backoff doit etre un nombre superieur ou egal a 1")

        if timeout is not None and (
                not isinstance(timeout, (int, float))
                or isinstance(timeout, bool)
                or not math.isfinite(timeout)
                or timeout <= 0):
            raise ValueError("timeout doit etre un nombre strictement positif")

        if callable(task_id):
            fn, task_id = task_id, None

        def register(f):
            if not callable(f):
                raise ValueError("La tache doit etre une fonction appelable")

            tid = task_id if task_id is not None else f.__name__

            if not isinstance(tid, str) or not tid.strip():
                raise ValueError("task_id doit etre une chaine non vide")

            if tid in self.tasks:
                raise ValueError(f"tache '{tid}' deja definie dans {self.dag_id}")

            self.tasks[tid] = TaskDef(tid, f, retries, retry_delay, retry_backoff, timeout)
            return TaskRef(self, tid)
    return register(fn) if fn else register

    def set_dependency(self, up: str, down: str) -> None:
        if up not in self.tasks or down not in self.tasks:
            raise KeyError(f"dependance inconnue {up} -> {down}")
        self.tasks[up].downstream.add(down)
        self.tasks[down].upstream.add(up)

    # ---- analyse du graphe
    def topological_order(self) -> list[str]:
        indeg = {t: len(d.upstream) for t, d in self.tasks.items()}
        ready = [t for t in self.tasks if indeg[t] == 0]
        order = []
        while ready:
            t = ready.pop(0)
            order.append(t)
            for d in sorted(self.tasks[t].downstream, key=list(self.tasks).index):
                indeg[d] -= 1
                if indeg[d] == 0:
                    ready.append(d)
        if len(order) != len(self.tasks):
            raise CycleError("cycle detecte entre : " + ", ".join(t for t in self.tasks if t not in order))
        return order

    def validate(self) -> None:
        if not self.tasks:
            raise ValueError(f"DAG '{self.dag_id}' sans tache")
        self.topological_order()

    def levels(self) -> dict[str, int]:
        lvl: dict[str, int] = {}
        for t in self.topological_order():
            lvl[t] = 1 + max((lvl[u] for u in self.tasks[t].upstream), default=-1)
        return lvl

    def edges(self) -> list[tuple[str, str]]:
        return [(u, t) for t, d in self.tasks.items() for u in sorted(d.upstream)]

    # ---- partitions (Backfill / planification)
    def partitions(self, start: str, end: str) -> list[dict]:
        s, e = date.fromisoformat(start), date.fromisoformat(end)
        if self.partition == "none":
            raise ValueError(f"'{self.dag_id}' n'est pas partitionne : pas de backfill")
        out, cur = [], s
        if self.partition == "day":
            while cur <= e:
                out.append({"start": cur.isoformat(), "end": cur.isoformat()})
                cur += timedelta(days=1)
            return out
        cur = date(s.year, s.month, 1)
        while cur <= e:
            last = date(cur.year, cur.month, calendar.monthrange(cur.year, cur.month)[1])
            out.append({"start": max(cur, s).isoformat(), "end": min(last, e).isoformat()})
            cur = last + timedelta(days=1)
        return out

    def params_for_fire(self, fire: datetime) -> tuple[dict, str]:
        """Parametres + cle logique d'un declenchement planifie (la partition = l'intervalle qui vient de se terminer)."""
        if self.partition == "none":
            return {}, fire.strftime("%Y%m%dT%H%M%S")
        if self.partition == "day":
            d = (fire - timedelta(days=1)).date()
            p = {"start": d.isoformat(), "end": d.isoformat()}
        else:
            last = fire.date().replace(day=1) - timedelta(days=1)
            p = {"start": last.replace(day=1).isoformat(), "end": last.isoformat()}
        return p, f"{p['start']}_{p['end']}"


def get_registry() -> dict[str, DAG]:
    return _REGISTRY


def load_dags(modules: list[str] | None = None) -> dict[str, DAG]:
    from . import config
    for m in modules or config.dag_modules():
        importlib.import_module(m)
    return _REGISTRY


def get_dag(dag_id: str) -> DAG:
    try:
        return _REGISTRY[dag_id]
    except KeyError:
        raise DagNotFound(f"DAG inconnu : {dag_id} (disponibles : {list(_REGISTRY)})") from None
