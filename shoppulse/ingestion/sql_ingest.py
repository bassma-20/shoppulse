"""Source 4 : base SQL operationnelle (src_inventory) - extraction INCREMENTALE par watermark."""
from __future__ import annotations

import numpy as np
import pandas as pd
from sqlalchemy import text

from ..contracts import validate_dataframe
from ..db import get_engine, now_iso, read_sql, upsert_df
from ..logger import get_logger
from .. import ops

log = get_logger("ingest.sql")
WAREHOUSES = ["SP-01", "RJ-01", "MG-01"]
BASELINE_TS = "2018-09-01 00:00:00"


def extract_inventory():
    """Lit uniquement les lignes modifiees depuis le dernier watermark. Retourne (valid, rejects, report, max_wm)."""
    wm = ops.get_watermark("inventory")
    df = read_sql(get_engine("source"),
                  "SELECT product_id, warehouse, stock_qty, reorder_level, unit_cost, last_updated "
                  "FROM src_inventory WHERE last_updated > :wm ORDER BY last_updated", {"wm": wm})
    log.info("SQL src_inventory : %d lignes depuis le watermark %s", len(df), wm)
    valid, rejects, report = validate_dataframe(df.astype("string"), "inventory")
    max_wm = max(valid["last_updated"]) if len(valid) else wm
    return valid, rejects, report, max_wm


def seed_source(max_products: int | None = None, seed: int = 42) -> int:
    """Peuple la base source avec un stock simule pour chaque produit Olist (si vide)."""
    from .csv_ingest import read_validated
    products, _, _ = read_validated("products", enforce_ratio=False)
    if max_products:
        products = products.head(max_products)
    rng = np.random.RandomState(seed)
    n = len(products)
    df = pd.DataFrame({
        "product_id": products["product_id"].values,
        "warehouse": rng.choice(WAREHOUSES, n),
        "stock_qty": rng.randint(0, 200, n),
        "reorder_level": rng.randint(10, 60, n),
        "unit_cost": np.round(rng.uniform(5, 300, n), 2),
        "last_updated": BASELINE_TS,
    })
    res = upsert_df(get_engine("source"), "src_inventory", df, ["product_id", "warehouse"], add_loaded_at=False)
    log.info("Base source alimentee : %s", res)
    return res["rows"]


def touch_source(n: int = 5) -> list[str]:
    """Simule l'activite du systeme source : modifie le stock de n lignes (nouveau last_updated)."""
    eng = get_engine("source")
    with eng.begin() as c:
        rows = c.execute(text("SELECT product_id, warehouse FROM src_inventory ORDER BY product_id LIMIT :n"),
                         {"n": n}).fetchall()
        ts = now_iso()
        for pid, wh in rows:
            c.execute(text("UPDATE src_inventory SET stock_qty = stock_qty + 7, last_updated = :ts "
                           "WHERE product_id = :p AND warehouse = :w"), {"ts": ts, "p": pid, "w": wh})
    log.info("Source modifiee : %d lignes de stock mises a jour", len(rows))
    return [r[0] for r in rows]
