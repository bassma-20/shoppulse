"""Planificateur ecrit a la main : boucle en arriere-plan qui declenche les DAG selon leur planification."""
from __future__ import annotations

import threading
import time
from datetime import datetime

from .cron import Schedule
from .dag import DAG
from .engine import Engine
from .log import get_logger

log = get_logger("shopflow.scheduler")


class Scheduler:
    def __init__(self, engine: Engine, dags: list[DAG], overrides: dict[str, str] | None = None, tick: float = 0.5):
        self.engine, self.tick = engine, tick
        self.schedules = {d.dag_id: Schedule((overrides or {}).get(d.dag_id) or d.schedule)
                          for d in dags if (overrides or {}).get(d.dag_id) or d.schedule}
        self.dags = {d.dag_id: d for d in dags if d.dag_id in self.schedules}
        self.next_fire: dict[str, datetime] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._active: dict[str, list[threading.Thread]] = {k: [] for k in self.dags}

    # ---- declenchement
    def _launch(self, dag: DAG, fire: datetime) -> None:
        self._active[dag.dag_id] = [t for t in self._active[dag.dag_id] if t.is_alive()]
        if len(self._active[dag.dag_id]) >= dag.max_active_runs:
            self.engine._event("WARNING", f"{dag.dag_id} : run precedent encore actif -> declenchement ignore (max_active_runs)")
            return
        params, key = dag.params_for_fire(fire)
        th = threading.Thread(target=lambda: self.engine.run(dag, params, key, trigger="schedule"), daemon=True)
        th.start()
        self._active[dag.dag_id].append(th)

    def _loop(self) -> None:
        now = datetime.now()
        self.next_fire = {k: s.next_after(now) for k, s in self.schedules.items()}
        last_beat = 0.0
        while not self._stop.is_set():
            now = datetime.now()
            if time.time() - last_beat > 2:
                try:
                    self.engine.store.beat("scheduler")
                except Exception:
                    pass
                last_beat = time.time()
            for dag_id, fire in list(self.next_fire.items()):
                if now >= fire:
                    self.next_fire[dag_id] = self.schedules[dag_id].next_after(now)   # coalesce : un seul run meme si retard
                    if self.engine.store.is_paused(dag_id):
                        continue
                    self.engine._event("INFO", f"{dag_id} : echeance {fire:%Y-%m-%d %H:%M:%S} -> declenchement")
                    self._launch(self.dags[dag_id], fire)
            self._stop.wait(self.tick)

    # ---- cycle de vie
    def start(self) -> "Scheduler":
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="shopflow-scheduler")
        self._thread.start()
        log.info("Scheduler demarre : %s", {k: s.expr for k, s in self.schedules.items()})
        return self

    def stop(self, wait: bool = True) -> None:
        self._stop.set()
        if self._thread and wait:
            self._thread.join(timeout=5)
        if wait:
            for ths in self._active.values():
                for t in ths:
                    t.join(timeout=30)

    def run_forever(self, duration: float = 0) -> None:
        self.start()
        t0 = time.time()
        try:
            while duration <= 0 or time.time() - t0 < duration:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()
