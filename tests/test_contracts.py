"""Exigence 4 : contrats (donnees + entre taches)."""
import json
import shutil

import pandas as pd
import pytest

from shoppulse.contracts import (
    ContractViolation, contract_columns, validate_dataframe, verify_manifest, write_manifest,
)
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


def test_task_contract_detects_tampering(tmp_path, monkeypatch):
    monkeypatch.setenv("SHOPPULSE_STAGING_HMAC_KEY", "test-key-" + "x" * 48)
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


def _create_signed_orders_staging(path, monkeypatch):
    monkeypatch.setenv("SHOPPULSE_STAGING_HMAC_KEY", "unit-test-secret-" + "x" * 48)
    path.mkdir(parents=True, exist_ok=True)
    (path / "orders.csv").write_text("order_id\norder-1\n", encoding="utf-8")
    write_manifest(
        path, "orders", producer="test", run_key="unit-test", rows=1,
        columns=contract_columns("orders"),
    )


def test_hmac_accepts_untampered_staging(tmp_path, monkeypatch):
    _create_signed_orders_staging(tmp_path, monkeypatch)
    manifest = verify_manifest(tmp_path, "orders")
    assert manifest["hmac_sha256"]


def test_hmac_rejects_csv_tampering(tmp_path, monkeypatch):
    _create_signed_orders_staging(tmp_path, monkeypatch)
    (tmp_path / "orders.csv").write_text("order_id\nforged-order\n", encoding="utf-8")
    with pytest.raises(ContractViolation, match="SHA-256"):
        verify_manifest(tmp_path, "orders")


def test_hmac_rejects_csv_and_manifest_tampering_together(tmp_path, monkeypatch):
    _create_signed_orders_staging(tmp_path, monkeypatch)
    csv_path = tmp_path / "orders.csv"
    csv_path.write_text("order_id\nforged-order\n", encoding="utf-8")
    manifest_path = tmp_path / "orders.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    from shoppulse.contracts import sha256_file
    manifest["sha256"] = sha256_file(csv_path)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ContractViolation, match="HMAC"):
        verify_manifest(tmp_path, "orders")


def test_hmac_rejects_modified_signature(tmp_path, monkeypatch):
    _create_signed_orders_staging(tmp_path, monkeypatch)
    manifest_path = tmp_path / "orders.manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["hmac_sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ContractViolation, match="HMAC"):
        verify_manifest(tmp_path, "orders")


def test_hmac_requires_secret_key(tmp_path, monkeypatch):
    monkeypatch.delenv("SHOPPULSE_STAGING_HMAC_KEY", raising=False)
    tmp_path.mkdir(exist_ok=True)
    (tmp_path / "orders.csv").write_text("order_id\norder-1\n", encoding="utf-8")
    with pytest.raises(ContractViolation, match="Cle HMAC absente"):
        write_manifest(
            tmp_path, "orders", producer="test", run_key="unit-test", rows=1,
            columns=contract_columns("orders"),
        )
