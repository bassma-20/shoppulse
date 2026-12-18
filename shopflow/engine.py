
"""Moteur d'execution : ordonnancement par dependances, parallelisme, Retry, Timeout, reprise, idempotence."""
from __future__ import annotations

import importlib
import multiprocessing
import queue
import sys
import threading
import time
import traceback

import cloudpickle

from .dag import DAG, FlowContext, TaskDef
from .errors import NonRetryableError, TaskTimeout
from .log import get_logger
from .store import StateStore, get_store, now

log = get_logger("shopflow.engine")
TERMINAL = ("success", "failed", "upstream_failed")


def _capture_settings():
    """Capture les valeurs de configuration modifiees dans le processus parent."""
    overrides = {}

    for module_name, module in tuple(sys.modules.items()):
        if module is None or not module_name.endswith(".settings"):
            continue

        values = {
            name: value
            for name, value in vars(module).items()
            if name.isupper()
        }

        if values:
            overrides[module_name] = values

    return overrides


def _apply_settings(overrides):
    """Applique les configurations du parent dans le processus enfant."""
    for module_name, values in overrides.items():
        module = importlib.import_module(module_name)

        for name, value in values.items():
            setattr(module, name, value)


def _process_task(payload: bytes, connection) -> None:
    """Point d'entree du processus enfant : execute une tache serialisee."""
    try:
        fn, args, settings_overrides = cloudpickle.loads(payload)

        # Synchroniser la configuration avant l'execution de la tache.
        _apply_settings(settings_overrides)

        result = fn(*args)

        try:
            response = cloudpickle.dumps(("success", result))
        except Exception:
            response = cloudpickle.dumps(("success", str(result)))

        connection.send_bytes(response)

    except BaseException as exc:
        response = cloudpickle.dumps((
            "error",
            type(exc).__module__,
            type(exc).__name__,
            str(exc),
            traceback.format_exc(),
        ))

        try:
            connection.send_bytes(response)
        except (BrokenPipeError, OSError):
            pass

    finally:
        connection.close()


def run_with_timeout(fn, seconds, *args):
    """Execute une tache dans un processus isole et l'arrete au timeout."""
    if not seconds:
        return fn(*args)

    try:
        settings_overrides = _capture_settings()
        payload = cloudpickle.dumps((fn, args, settings_overrides))

    except Exception as exc:
        raise RuntimeError(
            f"Impossible de preparer la tache pour le processus : {exc}"
        ) from exc

    ctx = multiprocessing.get_context("spawn")
    receive_conn, send_conn = ctx.Pipe(duplex=False)

    process = ctx.Process(
        target=_process_task,
        args=(payload, send_conn),
        daemon=True,
    )

    try:
        process.start()
        send_conn.close()

        if not receive_conn.poll(seconds):
            if process.is_alive():
                process.terminate()

            process.join(timeout=2)

            if process.is_alive():
                process.kill()
                process.join()

            raise TaskTimeout(f"timeout apres {seconds:g}s")

        try:
            response = cloudpickle.loads(receive_conn.recv_bytes())

        except (EOFError, OSError) as exc:
            process.join(timeout=1)
            raise RuntimeError(
                "Le processus de la tache s'est termine sans resultat."
            ) from exc

        process.join(timeout=2)

        status = response[0]

        if status == "success":
            return response[1]

        _, module_name, error_name, message, child_traceback = response

        if (
            module_name == NonRetryableError.__module__
            and error_name == "NonRetryableError"
        ):
            raise NonRetryableError(message)

        raise RuntimeError(
            f"{error_name}: {message}\n{child_traceback}"
        )

    finally:
        receive_conn.close()

        try:
            send_conn.close()
        except OSError:
            pass

        if process.pid is not None and process.is_alive():
            process.terminate()
            process.join(timeout=2)

            if process.is_alive():
                process.kill()
                process.join()



class Engine:
    def __init__(self, store: StateStore | None = None):
        self.store = store or get_store()
        self.store.ensure_schema()

    def _event(self, level, msg, run_id=None, task_id=None):
        getattr(log, level.lower(), log.info)("[%s%s] %s", run_id or "-", f"/{task_id}" if task_id else "", msg)
        try:
            self.store.add_event(level, msg, run_id, task_id)
        except Exception:  # le journal ne doit jamais casser un run
            pass

    # ------------------------------------------------------------------ execution d'une tache (thread dedie)
    def _worker(self, dag: DAG, td: TaskDef, run_id: str, key: str, params: dict, force: bool, out: queue.Queue):
        st = self.store
        try:
            base = (st.get_ti(run_id, td.task_id) or {}).get("attempt") or 0
            tries = td.retries + 1
            for k in range(1, tries + 1):
                attempt, t0 = base + k, time.time()
                st.upsert_ti(run_id, td.task_id, state="running", attempt=attempt, started_at=now(),
                             finished_at=None, duration_s=None, error=None, result=None)
                self._event("INFO", f"demarree (tentative {attempt})", run_id, td.task_id)
                try:
                    res = run_with_timeout(td.fn, td.timeout, FlowContext(dag.dag_id, run_id, td.task_id, key, params, attempt, force))
                    st.upsert_ti(run_id, td.task_id, state="success", finished_at=now(), duration_s=round(time.time() - t0, 3),
                                 result=None if res is None else str(res)[:500])
                    self._event("INFO", f"terminee en {time.time() - t0:.2f}s", run_id, td.task_id)
                    out.put((td.task_id, "success"))
                    return
                except Exception as exc:  # noqa: BLE001
                    msg = f"{type(exc).__name__}: {exc}"[:900]
                    if k < tries and not isinstance(exc, NonRetryableError):
                        delay = td.retry_delay * td.retry_backoff ** (k - 1)
                        st.upsert_ti(run_id, td.task_id, state="up_for_retry", error=msg, duration_s=round(time.time() - t0, 3))
                        self._event("WARNING", f"echec ({msg}) -> nouvel essai dans {delay:g}s ({k}/{tries - 1})", run_id, td.task_id)
                        time.sleep(delay)
                        continue
                    st.upsert_ti(run_id, td.task_id, state="failed", finished_at=now(), duration_s=round(time.time() - t0, 3), error=msg)
                    self._event("ERROR", f"ECHEC : {msg}", run_id, td.task_id)
                    out.put((td.task_id, "failed"))
                    return
        except Exception as exc:  # noqa: BLE001  (erreur interne : ne jamais bloquer la boucle)
            out.put((td.task_id, "failed"))
            self._event("ERROR", f"erreur interne du moteur : {exc}", run_id, td.task_id)

    # ------------------------------------------------------------------ run d'un DAG
    def run(self, dag: DAG, params: dict | None = None, logical_key: str | None = None, *, force: bool = False,
            trigger: str = "manual", only: list[str] | None = None) -> dict:
        """Execute un run.  Idempotence : un run deja 'success' est ignore (sauf force).
        Reprise : au relancement, les taches deja 'success' ne sont pas rejouees.
        only=[...] : execute uniquement ces taches (equivalent de `airflow tasks test`)."""
        dag.validate()
        st, params = self.store, dict(params or {})
        key = logical_key or time.strftime("%Y%m%dT%H%M%S")
        run_id = f"{dag.dag_id}__{key}"
        prev = st.get_run(run_id)
        if prev and prev["state"] == "success" and not force and not only:
            self._event("INFO", "run deja 'success' -> ignore (idempotence)", run_id)
            return {"run_id": run_id, "state": "skipped", "tasks": {}}

        order = dag.topological_order()
        selected = [t for t in order if (not only or t in only)]
        existing = {ti["task_id"]: ti for ti in st.list_tis(run_id)}
        states: dict[str, str] = {}
        for tid in selected:
            ti = existing.get(tid)
            if only or force or not ti or ti["state"] != "success":
                states[tid] = "queued"
                st.upsert_ti(run_id, tid, state="queued", finished_at=None, error=None, result=None,
                             attempt=(ti or {}).get("attempt") or 0)
            else:
                states[tid] = "success"            # reprise : resultat conserve
                self._event("INFO", "deja 'success' -> reutilisee (reprise)", run_id, tid)
        if not only:
            st.upsert_run(run_id=run_id, dag_id=dag.dag_id, logical_key=key, params=str(params), state="running",
                          triggered_by=trigger, attempts=((prev or {}).get("attempts") or 0) + 1, started_at=now())
        self._event("INFO", f"run demarre (declencheur={trigger}, force={force}, parametres={params})", run_id)

        out: queue.Queue = queue.Queue()
        running: set[str] = set()
        while True:
            changed = True
            while changed:                           # propagation des echecs vers l'aval
                changed = False
                for tid in selected:
                    if states[tid] == "queued" and any(states.get(u) in ("failed", "upstream_failed") for u in dag.tasks[tid].upstream):
                        states[tid] = "upstream_failed"
                        st.upsert_ti(run_id, tid, state="upstream_failed", finished_at=now(), error="une tache amont a echoue")
                        self._event("WARNING", "non executee : tache amont en echec (upstream_failed)", run_id, tid)
                        changed = True
            for tid in selected:                     # lancement des taches pretes (parallelisme borne)
                if (states[tid] == "queued" and len(running) < dag.max_parallel
                        and all(states.get(u, "success") == "success" for u in dag.tasks[tid].upstream)):
                    states[tid] = "running"
                    running.add(tid)
                    threading.Thread(target=self._worker, daemon=True, name=f"flow-{tid}",
                                     args=(dag, dag.tasks[tid], run_id, key, params, force, out)).start()
            if not running:
                break
            try:
                tid, outcome = out.get(timeout=0.2)
            except queue.Empty:
                continue
            running.discard(tid)
            states[tid] = outcome

        final = "success" if all(s == "success" for s in states.values()) else "failed"
        if not only:
            bad = [t for t, s in states.items() if s != "success"]
            st.upsert_run(run_id=run_id, dag_id=dag.dag_id, logical_key=key, params=str(params), state=final, triggered_by=trigger,
                          attempts=(st.get_run(run_id) or {}).get("attempts"), started_at=(st.get_run(run_id) or {}).get("started_at"),
                          finished_at=now())
            self._event("INFO" if final == "success" else "ERROR",
                        "run termine : success" if final == "success" else f"run en ECHEC (taches : {bad})", run_id)
        return {"run_id": run_id, "state": final, "tasks": states}
