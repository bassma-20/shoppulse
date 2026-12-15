"""Exigences 1, 5, 6, 7, 11, 13 : batch, idempotence, panne/reprise, ETL+ELT, logging, backfill."""
import hashlib
import os

import pytest

from shoppulse import settings
from shoppulse.db import get_engine, read_sql, table_count
from shoppulse.pipeline import PipelineFailed, backfill, run_batch, run_info, task_info

TABLES = ["dw_fact_orders", "dw_fact_order_items", "dw_dim_customer", "dw_dim_product", "dw_dim_seller",
          "mart_sales_monthly_category", "mart_orders_monthly", "mart_inventory_alerts", "stg_order_items"]


def fingerprint(table):
    df = read_sql(get_engine(), f"SELECT * FROM {table}").drop(columns=["loaded_at"], errors="ignore")
    df = df.round(6)   # SUM de flottants : l'ordre d'addition peut varier a ~1e-12 pres
    df = df.sort_values(list(df.columns)).reset_index(drop=True)
    return hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()


def test_batch_etl_and_elt_produce_tables():
    res = run_batch("2017-01-01", "2017-06-30", tag="full")
    assert res["status"] in ("COMPLETE", "SKIPPED")
    for t in TABLES:
        assert table_count(get_engine(), t) > 0, t
    fact = read_sql(get_engine(), "SELECT * FROM dw_fact_orders")
    assert fact["fx_brl_eur"].notna().all() and (fact["payment_value_eur"] < fact["payment_value"]).all()
    assert fact["order_id"].is_unique


def test_idempotence_same_data_after_rerun():
    run_batch("2017-01-01", "2017-06-30", tag="full", force=True)
    before = {t: (table_count(get_engine(), t), fingerprint(t)) for t in TABLES}
    run_batch("2017-01-01", "2017-06-30", tag="full", force=True)
    run_batch("2017-01-01", "2017-06-30", tag="full", force=True)
    after = {t: (table_count(get_engine(), t), fingerprint(t)) for t in TABLES}
    assert before == after


def test_completed_run_is_skipped_without_force():
    run_batch("2017-02-01", "2017-02-28", tag="skip")
    assert run_batch("2017-02-01", "2017-02-28", tag="skip")["status"] == "SKIPPED"


def test_crash_then_resume_skips_completed_tasks(monkeypatch):
    monkeypatch.setenv("SHOPPULSE_FAIL_AT", "elt_transform")
    with pytest.raises(PipelineFailed, match="Panne simulee"):
        run_batch("2017-03-01", "2017-03-31", tag="crash")
    a, b = ("2017-03-01", "2017-03-31")
    assert run_info(a, b, "crash")["state"] == "failed"
    assert task_info(a, b, "extract_csv", "crash")["state"] == "success"
    assert task_info(a, b, "elt_transform", "crash")["state"] == "failed"
    monkeypatch.delenv("SHOPPULSE_FAIL_AT")
    assert run_batch(a, b, tag="crash")["status"] == "COMPLETE"
    assert task_info(a, b, "extract_csv", "crash")["attempt"] == 1       # PAS rejouee
    assert task_info(a, b, "elt_transform", "crash")["attempt"] == 2     # reprise au point de panne
    assert run_info(a, b, "crash")["attempts"] == 2


def test_task_decoupling_transform_runs_without_raw_files(monkeypatch, tmp_path):
    run_batch("2017-04-01", "2017-04-30", tag="decouple")
    monkeypatch.setattr(settings, "RAW_DIR", tmp_path / "inexistant")       # sources CSV/plat INDISPONIBLES
    run_batch("2017-04-01", "2017-04-30", tag="decouple", only=["etl_transform_load"])   # lit uniquement le staging
    with pytest.raises(PipelineFailed, match="FileNotFoundError"):
        run_batch("2017-04-01", "2017-04-30", tag="decouple", only=["extract_csv"])


def test_backfill_partitions_and_idempotence():
    first = backfill("2017-01-01", "2017-03-31", tag="bf")
    assert [r["window"][0][:7] for r in first] == ["2017-01", "2017-02", "2017-03"]
    assert all(r["status"] == "COMPLETE" for r in first)
    n = table_count(get_engine(), "dw_fact_orders")
    second = backfill("2017-01-01", "2017-03-31", tag="bf")
    assert all(r["status"] == "SKIPPED" for r in second)
    assert table_count(get_engine(), "dw_fact_orders") == n


def test_empty_window_is_handled():
    assert run_batch("2015-01-01", "2015-01-31", tag="empty")["status"] == "COMPLETE"


def test_logging_file_and_db_events():
    run_batch("2017-05-01", "2017-05-31", tag="log")
    log_file = settings.LOG_DIR / "shoppulse.log"
    assert log_file.exists() and log_file.stat().st_size > 0
    from shopflow import get_store
    ev = get_store().list_events("shoppulse_batch__2017-05-01_2017-05-31_log")
    assert len(ev) >= 16 and any("terminee" in e["message"] for e in ev)
