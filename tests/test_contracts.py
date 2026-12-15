"""Exigence 4 : contrats (donnees + entre taches)."""
import shutil

import pandas as pd
import pytest

from shoppulse.contracts import ContractViolation, validate_dataframe, verify_manifest
from shoppulse.context import make_context
from shoppulse.ingestion import csv_ingest


def test_missing_column_is_fatal():
    df = pd.DataFrame({"order_id": ["a"], "customer_id": ["b"]})
    with pytest.raises(ContractViolation, match="colonnes manquantes"):
        validate_dataframe(df, "orders")


def test_invalid_rows_are_quarantined_with_reasons():
    valid, rejects, rep = csv_ingest.read_validated("order_items")
    assert rep["rows_rejected"] >= 1
    assert "below_min:price" in rejects["_reject_reason"].iloc[0]
    assert len(valid) + len(rejects) == rep["rows_in"]


def test_duplicate_keys_rejected():
    valid, rejects, _ = csv_ingest.read_validated("reviews")
    assert (rejects["_reject_reason"].str.contains("duplicate_key")).sum() == 3
    assert not valid.duplicated(["review_id", "order_id"]).any()


def test_too_many_rejects_fails_task():
    df = pd.DataFrame({"order_id": ["a"] * 10, "customer_id": ["b"] * 10, "order_status": ["???"] * 10,
                       "order_purchase_timestamp": ["2017-01-01"] * 10, "order_approved_at": [None] * 10,
                       "order_delivered_carrier_date": [None] * 10, "order_delivered_customer_date": [None] * 10,
                       "order_estimated_delivery_date": [None] * 10})
    with pytest.raises(ContractViolation, match="rejetees"):
        validate_dataframe(df, "orders")


def test_task_contract_detects_tampering(tmp_path):
    from shoppulse.pipeline import run_batch
    from shoppulse.context import make_context
    res = run_batch("2017-01-01", "2017-01-31", tag="contract_test")
    ctx = make_context("2017-01-01", "2017-01-31", tag="contract_test")
    verify_manifest(ctx.staging_dir, "orders")                      # conforme
    copy = tmp_path / "stg"; shutil.copytree(ctx.staging_dir, copy)
    (copy / "orders.csv").write_text((copy / "orders.csv").read_text() + "x,y\n")
    with pytest.raises(ContractViolation, match="SHA-256"):
        verify_manifest(copy, "orders")
    assert res["status"] in ("COMPLETE", "SKIPPED")
