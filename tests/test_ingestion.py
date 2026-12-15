"""Exigences 3, 8, 9, 10 : CSV + fichier plat decouples, API REST, base SQL, UPSERT."""
import os
import time

import pandas as pd
import pytest
import requests

from shoppulse import settings
from shoppulse.db import get_engine, read_sql, upsert_df
from shoppulse.ingestion import api_ingest, flat_ingest, sql_ingest
from shoppulse.resilience import TaskTimeout, call_with_retry, run_with_timeout


def _fault(**body):
    requests.post(f"{settings.API_BASE_URL}/api/v1/_admin/fault", json=body)


def test_flat_file_fixed_width_roundtrip():
    df = flat_ingest.read_flat()
    src = pd.read_csv(settings.RAW_DIR / "olist_order_payments_dataset.csv")
    assert len(df) == len(src)
    assert set(df.columns) == {"order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"}
    assert abs(df["payment_value"].astype(float).sum() - src["payment_value"].sum()) < 1


def test_api_retry_recovers_from_transient_failures():
    _fault(mode="fail_n", n=2)
    df = api_ingest.fetch_fx_rates("2017-01-01", "2017-01-10")
    assert len(df) == 10
    assert requests.get(f"{settings.API_BASE_URL}/api/v1/health").json()["calls"] == 3   # 2 echecs + 1 succes


def test_api_gives_up_after_max_attempts():
    _fault(mode="fail_always")
    with pytest.raises(requests.HTTPError):
        api_ingest.fetch_fx_rates("2017-01-01", "2017-01-03")
    assert requests.get(f"{settings.API_BASE_URL}/api/v1/health").json()["calls"] == settings.RETRY_ATTEMPTS


def test_api_timeout():
    _fault(mode="slow", seconds=3)       # API_TIMEOUT_S = 1 dans les tests
    with pytest.raises(requests.Timeout):
        api_ingest.fetch_fx_rates("2017-01-01", "2017-01-03")


def test_api_client_error_is_not_retried():
    _fault(mode="off")
    with pytest.raises(requests.HTTPError):
        api_ingest.fetch_fx_rates("2017-02-01", "2017-01-01")   # intervalle invalide -> 400
    assert requests.get(f"{settings.API_BASE_URL}/api/v1/health").json()["calls"] == 1


def test_generic_retry_and_timeout():
    box = {"n": 0}

    def flaky():
        box["n"] += 1
        if box["n"] < 3:
            raise ConnectionError("boom")
        return "ok"
    assert call_with_retry(flaky, name="t", attempts=3, base_delay=0.01) == "ok"
    with pytest.raises(TaskTimeout):
        run_with_timeout(time.sleep, 0.2, 2)


def test_sql_incremental_extraction_and_upsert():
    from shoppulse import ops
    eng_dw = get_engine("dw")
    ops.set_watermark("inventory", ops.WATERMARK_DEFAULT)   # etat initial maitrise
    v1, _, _, wm1 = sql_ingest.extract_inventory()
    assert len(v1) > 0
    upsert_df(eng_dw, "stg_inventory", v1, ["product_id", "warehouse"])
    ops.set_watermark("inventory", wm1)
    v2, _, _, _ = sql_ingest.extract_inventory()
    assert len(v2) == 0                                    # rien de nouveau
    touched = sql_ingest.touch_source(4)
    v3, _, _, wm3 = sql_ingest.extract_inventory()
    assert len(v3) == 4 and wm3 > wm1                      # delta uniquement
    res = upsert_df(eng_dw, "stg_inventory", v3, ["product_id", "warehouse"])
    assert res == {"rows": 4, "inserted": 0, "updated": 4}  # UPDATE, pas d'INSERT
    ops.set_watermark("inventory", wm3)


def test_upsert_insert_then_update_no_duplicates():
    eng = get_engine("dw")
    df = pd.DataFrame({"seller_id": ["t1", "t2"], "city": ["a", "b"]})
    assert upsert_df(eng, "dw_dim_seller", df, ["seller_id"])["inserted"] == 2
    df.loc[0, "city"] = "CHANGED"
    df = pd.concat([df, pd.DataFrame({"seller_id": ["t3"], "city": ["c"]})])
    res = upsert_df(eng, "dw_dim_seller", df, ["seller_id"])
    assert res == {"rows": 3, "inserted": 1, "updated": 2}
    out = read_sql(eng, "SELECT seller_id, city FROM dw_dim_seller WHERE seller_id IN ('t1','t2','t3') ORDER BY 1")
    assert out["city"].tolist() == ["CHANGED", "b", "c"]
