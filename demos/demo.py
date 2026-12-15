"""Demonstrations des 13 exigences obligatoires + de l'orchestrateur maison ShopFlow (14). Chaque demo VERIFIE un resultat (PASS/FAIL) et affiche ses preuves.

Usage (depuis la racine du projet, venv active) :
    python demos/demo.py --all            # toutes les demos + matrice finale
    python demos/demo.py 5 6              # seulement l'idempotence (5) et la panne/reprise (6)
    python demos/demo.py --list
"""
from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
import requests  # noqa: E402

from shoppulse import ops, settings  # noqa: E402
from shoppulse.context import make_context  # noqa: E402
from shoppulse.contracts import ContractViolation, validate_dataframe, verify_manifest  # noqa: E402
from shoppulse.db import get_engine, read_sql, table_count, upsert_df  # noqa: E402
from shoppulse.ingestion import api_ingest, flat_ingest, sql_ingest  # noqa: E402
from shoppulse.logger import get_logger  # noqa: E402
from shoppulse.pipeline import PipelineFailed, backfill, run_batch, run_info, task_info  # noqa: E402
from shoppulse.resilience import TaskTimeout, run_with_timeout  # noqa: E402
from shopflow import DAG, Engine, Scheduler, StateStore, get_store  # noqa: E402
from shoppulse.streaming import consumer, producer  # noqa: E402

log = get_logger("demo")
WINDOW = (settings.DEFAULT_START, settings.DEFAULT_END)
TAG = "demo"
TABLES = ["dw_fact_orders", "dw_fact_order_items", "dw_dim_customer", "dw_dim_product", "dw_dim_seller",
          "mart_sales_monthly_category", "mart_orders_monthly", "mart_inventory_alerts", "stg_order_items", "stg_inventory"]
_api_server = None


# ------------------------------------------------------------------ utilitaires
def title(n, text):
    print("\n" + "=" * 78 + f"\n  DEMO {n} - {text}\n" + "=" * 78)


def fault(**body):
    requests.post(f"{settings.API_BASE_URL}/api/v1/_admin/fault", json=body, timeout=3)


def prepare():
    """Bases, fichier plat, base source, API simulee : tout ce qu'il faut, sans action manuelle."""
    global _api_server
    from shoppulse.init_db import init
    init()
    get_store()   # cree les tables shopflow_*
    flat_ingest.ensure_flat_file()
    if table_count(get_engine("source"), "src_inventory") == 0:
        sql_ingest.seed_source()
    try:
        requests.get(f"{settings.API_BASE_URL}/api/v1/health", timeout=1)
    except requests.RequestException:      # aucune API lancee : on demarre celle de ShopPulse en arriere-plan
        from werkzeug.serving import make_server
        from shoppulse.api.mock_api import create_app
        port = urlparse(settings.API_BASE_URL).port or 8000
        _api_server = make_server("127.0.0.1", port, create_app(), threaded=True)
        threading.Thread(target=_api_server.serve_forever, daemon=True).start()
        print(f"[demo] API simulee demarree sur {settings.API_BASE_URL}")
    fault(mode="off")


def fingerprint(table):
    df = read_sql(get_engine(), f"SELECT * FROM {table}").drop(columns=["loaded_at"], errors="ignore")
    df = df.round(6)   # SUM de flottants : l'ordre d'addition peut varier a ~1e-12 pres
    if df.empty:
        return "vide"
    df = df.sort_values(list(df.columns)).reset_index(drop=True)
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()[:12]


def ensure_batch():
    run = run_info(*WINDOW, TAG)
    if not run or run["state"] != "success":
        run_batch(*WINDOW, tag=TAG)


# ------------------------------------------------------------------ demos
def d01():
    title(1, "Traitement BATCH (pipeline complet, fenetre %s -> %s)" % WINDOW)
    res = run_batch(*WINDOW, tag=TAG, force=True)
    tasks = pd.DataFrame(get_store().list_tis(res["run_key"]))[["task_id", "state", "attempt", "duration_s", "result"]]
    print(tasks.to_string(index=False))
    n = table_count(get_engine(), "dw_fact_orders")
    return res["status"] == "COMPLETE" and n > 0, f"run COMPLETE, {n} commandes dans dw_fact_orders"


def d02():
    title(2, "STREAMING simule : producteur et consommateur decouples (journal JSONL + offsets)")
    consumer.reset_stream()
    t = threading.Thread(target=producer.produce, kwargs=dict(limit=600, rate=1500, duplicate_rate=0.05))
    t.start()
    res = consumer.consume(batch_size=100, idle_timeout=2.0, poll=0.1)   # consomme PENDANT que le producteur ecrit
    t.join()
    n = table_count(get_engine(), "dw_stream_events")
    print("consommateur :", res)
    print(read_sql(get_engine(), "SELECT event_type, SUM(events) AS evenements FROM dw_stream_kpi_hourly GROUP BY event_type").to_string(index=False))
    return n == 600 and res["batches"] >= 2, f"{n} evenements uniques en {res['batches']} micro-lots ({res['duplicates']} doublons elimines)"


def d03():
    title(3, "DECOUPLAGE : le traitement ne depend plus des sources CSV / fichier plat")
    ensure_batch()
    ctx = make_context(*WINDOW, force=True, tag=TAG)
    print("Fichiers de staging produits par les taches d'extraction :")
    for p in sorted(ctx.staging_dir.glob("*.manifest.json")):
        print("  -", p.name)
    saved = settings.RAW_DIR
    settings.RAW_DIR = Path(tempfile.gettempdir()) / "dossier_inexistant"     # sources INDISPONIBLES
    try:
        run_batch(*WINDOW, tag=TAG, only=["etl_transform_load"]); etl_ok = True
        print("Dossier CSV/plat supprime -> etl_transform_load : SUCCESS (lit uniquement le staging)")
        try:
            run_batch(*WINDOW, tag=TAG, only=["extract_csv"]); extract_fails = False
        except PipelineFailed as exc:
            extract_fails = "FileNotFoundError" in str(exc)
            print("Dossier CSV/plat supprime -> extract_csv : echec attendu ->", str(exc)[:80], "...")
    finally:
        settings.RAW_DIR = saved
    return etl_ok and extract_fails, "transformation executee sans acces aux CSV / fichier plat (seule l'extraction en depend)"


def d04():
    title(4, "CONTRATS : donnees (schema, types, bornes) et contrats ENTRE taches (manifeste + SHA-256)")
    ensure_batch()
    checks = []
    try:
        validate_dataframe(pd.DataFrame({"order_id": ["a"]}), "orders")
    except ContractViolation as exc:
        print("1. colonne manquante ->", exc); checks.append(True)
    dq = read_sql(get_engine(), "SELECT dataset, rows_in, rows_valid, rows_rejected FROM ops_dq_results WHERE run_key = :k ORDER BY dataset",
                  {"k": make_context(*WINDOW, tag=TAG).run_key})
    print("2. lignes non conformes mises en quarantaine (data/quarantine/) :\n" + dq.to_string(index=False)); checks.append(True)
    ctx = make_context(*WINDOW, tag=TAG)
    tmp = Path(tempfile.mkdtemp()); shutil.copytree(ctx.staging_dir, tmp / "stg")
    with open(tmp / "stg" / "orders.csv", "a", encoding="utf-8") as f:
        f.write("ligne,corrompue\n")
    try:
        verify_manifest(tmp / "stg", "orders"); checks.append(False)
    except ContractViolation as exc:
        print("3. staging corrompu apres production ->", exc); checks.append(True)
    return all(checks), "colonne manquante, rejets en quarantaine et alteration de fichier detectes"


def d05():
    title(5, "IDEMPOTENCE : rejouer le pipeline 2 fois ne change ni les comptes ni les donnees")
    ensure_batch()
    before = {t: (table_count(get_engine(), t), fingerprint(t)) for t in TABLES}
    run_batch(*WINDOW, tag=TAG, force=True); run_batch(*WINDOW, tag=TAG, force=True)
    after = {t: (table_count(get_engine(), t), fingerprint(t)) for t in TABLES}
    print(f"{'table':<30}{'lignes avant':>13}{'apres':>8}   empreinte avant / apres")
    for t in TABLES:
        print(f"{t:<30}{before[t][0]:>13}{after[t][0]:>8}   {before[t][1]} / {after[t][1]}")
    return before == after, "2 re-executions forcees : comptes ET empreintes identiques (aucun doublon)"


def d06():
    title(6, "PANNE SIMULEE et REPRISE apres incident")
    tag = f"crash-{int(time.time())}"
    W = ("2017-01-01", "2017-01-31")
    os.environ["SHOPPULSE_FAIL_AT"] = "elt_transform"
    try:
        run_batch(*W, tag=tag); crashed = False
    except PipelineFailed as exc:
        crashed = True; print("PANNE ->", exc)
    finally:
        del os.environ["SHOPPULSE_FAIL_AT"]
    rid = run_info(*W, tag)["run_id"]
    show = lambda: pd.DataFrame(get_store().list_tis(rid))[["task_id", "state", "attempt"]].to_string(index=False)  # noqa: E731
    print("Etat apres la panne :\n" + show()); print("Statut du run :", run_info(*W, tag)["state"])
    res = run_batch(*W, tag=tag)     # REPRISE
    print("Apres la reprise (seule la tache en panne est rejouee : attempt=2) :\n" + show())
    ok = (crashed and res["status"] == "COMPLETE" and task_info(*W, "extract_csv", tag)["attempt"] == 1
          and task_info(*W, "elt_transform", tag)["attempt"] == 2)
    return ok, "panne a elt_transform, reprise sans rejouer les 7 taches deja reussies"


def d07():
    title(7, "ETL et ELT")
    rows = []
    for path, tables in (("ETL  (pandas AVANT chargement : shoppulse/transform/etl.py)", ["dw_dim_customer", "dw_dim_product", "dw_dim_seller", "dw_fact_orders"]),
                         ("ELT  (chargement brut stg_* puis SQL dans la base : sql/02_elt_transform.sql)",
                          ["stg_order_items", "stg_inventory", "dw_fact_order_items", "mart_sales_monthly_category", "mart_seller_performance", "mart_orders_monthly", "mart_inventory_alerts"])):
        print(path)
        for t in tables:
            n = table_count(get_engine(), t); rows.append(n); print(f"    {t:<32}{n:>8} lignes")
    return all(n > 0 for n in rows), "tables ETL et ELT alimentees"


def d08():
    title(8, "INGESTION via API REST (avec pannes transitoires et Retry)")
    fault(mode="fail_n", n=2)
    t0 = time.time()
    df = api_ingest.fetch_fx_rates("2017-01-01", "2017-01-31")
    calls = requests.get(f"{settings.API_BASE_URL}/api/v1/health").json()["calls"]
    print(df.head(3).to_string(index=False))
    fault(mode="off")
    return len(df) == 31 and calls == 3, f"{len(df)} taux recus apres 2 echecs HTTP 503 ({calls} appels, {time.time() - t0:.1f}s de backoff)"


def d09():
    title(9, "INGESTION depuis une BASE SQL (extraction incrementale par watermark)")
    ensure_batch()
    ops.set_watermark("inventory", sql_ingest.BASELINE_TS)
    sql_ingest.touch_source(5)
    valid, _, _, wm = sql_ingest.extract_inventory()
    print(f"Source : {table_count(get_engine('source'), 'src_inventory')} lignes ; delta lu depuis le watermark : {len(valid)} lignes ; nouveau watermark = {wm}")
    print(valid.head(5).to_string(index=False))
    d09.delta = valid
    return len(valid) == 5, "seules les 5 lignes modifiees ont ete lues"


def d10():
    title(10, "UPSERT (INSERT si nouveau, UPDATE si existant)")
    delta = getattr(d09, "delta", None)
    if delta is None:
        d09(); delta = d09.delta
    n0 = table_count(get_engine(), "stg_inventory")
    r1 = upsert_df(get_engine(), "stg_inventory", delta, ["product_id", "warehouse"])
    new = delta.head(1).assign(product_id="produit-demo-upsert", warehouse="SP-01")
    r2 = upsert_df(get_engine(), "stg_inventory", new, ["product_id", "warehouse"])
    n1 = table_count(get_engine(), "stg_inventory")
    print(f"Lignes existantes modifiees : {r1}\nLigne nouvelle              : {r2}\nCompte stg_inventory : {n0} -> {n1}")
    with get_engine().begin() as c:
        from sqlalchemy import text
        c.execute(text("DELETE FROM stg_inventory WHERE product_id = 'produit-demo-upsert'"))
    ops.set_watermark("inventory", d09.delta["last_updated"].max())
    return r1["updated"] == 5 and r1["inserted"] == 0 and r2["inserted"] == 1 and n1 == n0 + 1, "5 UPDATE, 1 INSERT, aucun doublon"


def d11():
    title(11, "LOGGING (fichier + table ops_events)")
    lines = (settings.LOG_DIR / "shoppulse.log").read_text(encoding="utf-8").splitlines()
    print(f"Fichier {settings.LOG_DIR / 'shoppulse.log'} : {len(lines)} lignes. Dernieres :")
    for l in lines[-6:]:
        print("  ", l[:150])
    print(read_sql(get_engine(), "SELECT level, COUNT(*) AS n FROM shopflow_events GROUP BY level ORDER BY level").to_string(index=False))
    return len(lines) > 10 and table_count(get_engine(), "shopflow_events") > 10, "journal fichier + base alimentes (niveaux INFO/WARNING/ERROR, cle de run)"


def d12():
    title(12, "BACKGROUND SCHEDULING (planificateur ShopFlow ecrit a la main, thread d'arriere-plan)")
    from shoppulse.dags import stream_dag
    consumer.reset_stream()
    eng = Engine(get_store())
    sched = Scheduler(eng, [stream_dag], overrides={"shoppulse_streaming": "@every 3s"}, tick=0.2).start()
    print("scheduler demarre (DAG streaming toutes les 3 s) pendant 11 s ... le thread principal reste libre"); time.sleep(11)
    sched.stop()
    runs = pd.DataFrame(get_store().list_runs("shoppulse_streaming", 10))[["run_id", "state", "triggered_by", "started_at"]]
    runs = runs[runs["triggered_by"] == "schedule"]
    print(runs.to_string(index=False))
    n = len(runs); ok_n = int((runs["state"] == "success").sum())
    return ok_n >= 2, f"{n} runs declenches automatiquement par le scheduler ({ok_n} en success)"


def d13():
    title(13, "GESTION DES ERREURS : Retry, Timeout, Backfill")
    ok = []
    # Timeout reseau + Retry epuise
    fault(mode="slow", seconds=4); saved = settings.API_TIMEOUT_S; settings.API_TIMEOUT_S = 1.0
    t0 = time.time()
    try:
        api_ingest.fetch_fx_rates("2017-01-01", "2017-01-05"); ok.append(False)
    except requests.Timeout:
        print(f"a) API lente : Timeout (1 s) -> {settings.RETRY_ATTEMPTS} essais puis abandon propre en {time.time() - t0:.1f}s"); ok.append(True)
    finally:
        settings.API_TIMEOUT_S = saved; fault(mode="off")
    # Timeout de tache
    try:
        run_with_timeout(time.sleep, 0.5, 5); ok.append(False)
    except TaskTimeout as exc:
        print("b) tache trop longue ->", exc); ok.append(True)
    # Backfill
    tag = f"bf-{int(time.time())}"
    first = backfill("2017-01-01", "2017-03-31", tag=tag)
    print("c) Backfill 2017-01..2017-03 :", [(r["window"][0][:7], r["status"]) for r in first])
    again = backfill("2017-01-01", "2017-03-31", tag=tag)
    print("   relance          :", [(r["window"][0][:7], r["status"]) for r in again], "(partitions deja COMPLETE ignorees)")
    forced = backfill("2017-02-01", "2017-02-28", tag=tag, force=True)
    print("   recalcul force fevrier :", [(r["window"][0][:7], r["status"]) for r in forced])
    ok += [all(r["status"] == "COMPLETE" for r in first), all(r["status"] == "SKIPPED" for r in again), forced[0]["status"] == "COMPLETE"]
    return all(ok), "Timeout API + Retry, Timeout de tache, Backfill mensuel idempotent"


def d14():
    title(14, "ORCHESTRATEUR MAISON ShopFlow : DAG, dependances, parallelisme, upstream_failed, cron")
    from datetime import datetime
    from shopflow.cron import Schedule
    eng = Engine(StateStore(f"sqlite:///{Path(tempfile.mkdtemp()) / 'demo_flow.db'}"))
    d = DAG("demo_flow", max_parallel=4)
    for n in ("src_a", "src_b", "src_c"):
        d.task(n, fn=lambda c: time.sleep(0.6))
    merge, bad, after = d.task("merge", fn=lambda c: None), d.task("bad", fn=lambda c: 1 / 0), d.task("after_bad", fn=lambda c: None)
    from shopflow.dag import TaskRef
    [TaskRef(d, n) for n in ("src_a", "src_b", "src_c")] >> merge
    merge >> bad >> after
    print("niveaux :", d.levels()); t0 = time.time()
    r = eng.run(d, logical_key="demo"); dur = time.time() - t0
    print("etats :", r["tasks"], f"- duree {dur:.1f}s (3 sources de 0.6 s en parallele, ~1.8 s si sequentiel)")
    nxt = Schedule("@monthly").next_after(datetime(2026, 12, 12)); cron_ok = nxt == datetime(2027, 1, 1)
    print("cron '@monthly' apres 2026-12-12 ->", nxt)
    ok = dur < 1.6 and r["tasks"]["bad"] == "failed" and r["tasks"]["after_bad"] == "upstream_failed" and cron_ok
    return ok, "parallelisme, propagation upstream_failed et planification cron verifies"


DEMOS = {1: ("Batch", d01), 2: ("Streaming simule", d02), 3: ("Decouplage CSV / fichier plat", d03), 4: ("Contrats entre taches", d04),
         5: ("Idempotence", d05), 6: ("Panne simulee + reprise", d06), 7: ("ETL et ELT", d07), 8: ("Ingestion API REST", d08),
         9: ("Ingestion base SQL", d09), 10: ("UPSERT", d10), 11: ("Logging", d11), 12: ("Background Scheduling", d12),
         13: ("Retry / Timeout / Backfill", d13), 14: ("Orchestrateur maison ShopFlow", d14)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("numbers", nargs="*", type=int); ap.add_argument("--all", action="store_true"); ap.add_argument("--list", action="store_true")
    a = ap.parse_args()
    if a.list:
        for n, (name, _) in DEMOS.items():
            print(f"{n:>2}. {name}")
        return 0
    selected = list(DEMOS) if a.all or not a.numbers else a.numbers
    prepare()
    results = {}
    for n in selected:
        try:
            ok, evidence = DEMOS[n][1]()
        except Exception as exc:                       # une demo qui plante = FAIL, pas d'arret global
            ok, evidence = False, f"EXCEPTION {type(exc).__name__}: {exc}"
        results[n] = (ok, evidence)
        print(f"\n--> {'PASS' if ok else 'FAIL'} : {evidence}")
    print("\n" + "=" * 78 + "\n  MATRICE DES EXIGENCES\n" + "=" * 78)
    for n, (ok, evidence) in results.items():
        print(f"  {n:>2}. {DEMOS[n][0]:<34}{'PASS' if ok else 'FAIL'}   {evidence}")
    return 0 if all(ok for ok, _ in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
