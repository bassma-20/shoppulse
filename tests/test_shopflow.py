"""ShopFlow : orchestrateur maison (DAG, dependances, parallelisme, retry, timeout, reprise, cron, scheduler, backfill)."""
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path

import pytest

from shopflow import DAG, CycleError, Engine, NonRetryableError, Scheduler, StateStore, backfill
from shopflow.cron import Schedule


@pytest.fixture()
def eng():
    return Engine(StateStore(f"sqlite:///{Path(tempfile.mkdtemp()) / 'flow.db'}"))


def test_dependencies_topological_order_and_levels():
    d = DAG("t_topo")
    a, b, c, e = (d.task(n, fn=lambda x: None) for n in "abce")
    a >> [b, c] >> e
    order = d.topological_order()
    assert order.index("a") < order.index("b") < order.index("e") and order.index("c") < order.index("e")
    assert d.levels() == {"a": 0, "b": 1, "c": 1, "e": 2}


def test_cycle_detected():
    d = DAG("t_cycle")
    a, b = d.task("a", fn=lambda x: None), d.task("b", fn=lambda x: None)
    a >> b >> a
    with pytest.raises(CycleError):
        d.validate()


def test_independent_tasks_run_in_parallel(eng):
    d = DAG("t_par", max_parallel=4)
    for n in "abcd":
        d.task(n, fn=lambda c: time.sleep(0.5))
    t0 = time.time()
    r = eng.run(d, logical_key="k")
    assert r["state"] == "success" and time.time() - t0 < 1.4      # 4 x 0.5 s en sequentiel = 2 s


def test_max_parallel_is_respected(eng):
    d = DAG("t_maxpar", max_parallel=1)
    for n in "abc":
        d.task(n, fn=lambda c: time.sleep(0.3))
    t0 = time.time(); eng.run(d, logical_key="k")
    assert time.time() - t0 >= 0.9


def test_retry_then_success_and_attempt_counter(eng):
    box = {"n": 0}

    def flaky(c):
        box["n"] += 1
        if box["n"] < 3:
            raise ConnectionError("reseau")
        return "ok"
    d = DAG("t_retry"); d.task("x", fn=flaky, retries=3, retry_delay=0.05)
    r = eng.run(d, logical_key="k")
    assert r["state"] == "success" and eng.store.get_ti("t_retry__k", "x")["attempt"] == 3


def test_failure_propagates_upstream_failed_and_non_retryable(eng):
    calls = {"n": 0}

    def bad(c):
        calls["n"] += 1
        raise NonRetryableError("contrat viole")
    d = DAG("t_fail")
    a, b, c = d.task("a", fn=bad, retries=5), d.task("b", fn=lambda x: None), d.task("c", fn=lambda x: None)
    a >> b >> c
    r = eng.run(d, logical_key="k")
    assert r["state"] == "failed" and calls["n"] == 1              # pas de retry
    assert r["tasks"] == {"a": "failed", "b": "upstream_failed", "c": "upstream_failed"}
    assert eng.store.get_run("t_fail__k")["state"] == "failed"


def test_timeout(eng):
    d = DAG("t_to"); d.task("slow", fn=lambda c: time.sleep(3), timeout=0.3)
    t0 = time.time(); r = eng.run(d, logical_key="k")
    assert r["state"] == "failed" and time.time() - t0 < 2
    assert "timeout" in eng.store.get_ti("t_to__k", "slow")["error"].lower()


def test_resume_reruns_only_unfinished_tasks_and_idempotence(eng):
    runs = {"a": 0, "b": 0}
    ok = {"b": False}

    def fa(c): runs["a"] += 1
    def fb(c):
        runs["b"] += 1
        if not ok["b"]:
            raise RuntimeError("panne")
    d = DAG("t_resume"); a, b = d.task("a", fn=fa), d.task("b", fn=fb); a >> b
    assert eng.run(d, logical_key="k")["state"] == "failed"
    ok["b"] = True
    assert eng.run(d, logical_key="k")["state"] == "success"
    assert runs == {"a": 1, "b": 2}                                 # 'a' PAS rejouee
    assert eng.run(d, logical_key="k")["state"] == "skipped"        # run deja reussi -> ignore
    assert eng.run(d, logical_key="k", force=True)["state"] == "success" and runs == {"a": 2, "b": 3}


def test_only_runs_selected_tasks(eng):
    seen = []
    d = DAG("t_only"); a, b = d.task("a", fn=lambda c: seen.append("a")), d.task("b", fn=lambda c: seen.append("b")); a >> b
    eng.run(d, logical_key="k", only=["b"])
    assert seen == ["b"]


def test_cron_and_every():
    assert Schedule("@monthly").next_after(datetime(2026, 12, 12, 10, 0)) == datetime(2027, 1, 1)
    assert Schedule("*/5 * * * *").next_after(datetime(2026, 1, 1, 10, 3, 30)) == datetime(2026, 1, 1, 10, 5)
    assert Schedule("30 8 * * 1").next_after(datetime(2026, 12, 12)) == datetime(2026, 12, 14, 8, 30)   # lundi
    assert Schedule("@every 90s").next_after(datetime(2026, 1, 1)) == datetime(2026, 1, 1, 0, 1, 30)
    with pytest.raises(ValueError):
        Schedule("pas une expression")


def test_scheduler_triggers_runs_in_background(eng):
    n = {"v": 0}
    d = DAG("t_sched", schedule="@every 1s"); d.task("x", fn=lambda c: n.__setitem__("v", n["v"] + 1))
    s = Scheduler(eng, [d], tick=0.1).start()
    time.sleep(3.6); s.stop()
    runs = eng.store.list_runs("t_sched")
    assert len(runs) >= 3 and all(r["triggered_by"] == "schedule" for r in runs) and n["v"] >= 3
    assert eng.store.last_beat() is not None


def test_scheduler_pause(eng):
    d = DAG("t_pause", schedule="@every 1s"); d.task("x", fn=lambda c: None)
    eng.store.set_paused("t_pause", True)
    s = Scheduler(eng, [d], tick=0.1).start(); time.sleep(2.2); s.stop()
    assert eng.store.list_runs("t_pause") == []


def test_backfill_partitions_skip_done(eng):
    d = DAG("t_bf", partition="month"); d.task("x", fn=lambda c: c.params["start"])
    first = backfill(eng, d, "2017-01-15", "2017-03-10")
    assert [r["window"] for r in first] == [("2017-01-15", "2017-01-31"), ("2017-02-01", "2017-02-28"), ("2017-03-01", "2017-03-10")]
    assert all(r["state"] == "success" for r in first)
    assert all(r["state"] == "skipped" for r in backfill(eng, d, "2017-01-15", "2017-03-10"))
from shopflow.engine import redact_sensitive_data


def test_redact_sensitive_data():
    params = {
        "username": "admin",
        "password": "mypassword",
        "api_token": "secret123",
        "config": {
            "client_secret": "abc123"
        }
    }

    safe = redact_sensitive_data(params)

    assert safe["username"] == "admin"
    assert safe["password"] == "***MASKED***"
    assert safe["api_token"] == "***MASKED***"
    assert safe["config"]["client_secret"] == "***MASKED***"

    # Les paramètres originaux ne doivent pas être modifiés.
    assert params["password"] == "mypassword"
def test_original_params_preserved_for_task(eng):
    received = {}

    def check_params(c):
        received.update(c.params)

    d = DAG("t_secrets_execution")
    d.task("check", fn=check_params)

    params = {"password": "mypassword", "username": "admin"}

    r = eng.run(d, logical_key="k", params=params)

    assert r["state"] == "success"
    assert received["password"] == "mypassword"
    assert received["username"] == "admin"
def test_secrets_are_masked_in_database(eng):
    d = DAG("t_secrets_db")
    d.task("check", fn=lambda c: None)

    params = {
        "username": "admin",
        "password": "mypassword",
        "api_token": "secret123"
    }

    eng.run(d, logical_key="k", params=params)

    run = eng.store.get_run("t_secrets_db__k")

    assert run is not None
    assert "mypassword" not in run["params"]
    assert "secret123" not in run["params"]
    assert "***MASKED***" in run["params"]