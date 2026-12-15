"""ELT : Extract + LOAD brut dans stg_* (UPSERT), puis Transform EN SQL dans la base (sql/02_elt_transform.sql)."""
from __future__ import annotations

from .. import ops, settings
from ..context import RunContext
from ..contracts import verify_manifest
from ..db import get_engine, run_sql_file, upsert_df
from ..logger import get_logger
from ..staging import read_staging

log = get_logger("elt")


def load_raw(ctx: RunContext) -> int:
    """Tache 'elt_load_raw' : charge les donnees BRUTES (aucune transformation) dans la zone stg_*."""
    eng = get_engine("dw")
    items = upsert_df(eng, "stg_order_items", read_staging(ctx, "order_items"), ["order_id", "order_item_id"])
    inv = upsert_df(eng, "stg_inventory", read_staging(ctx, "inventory"), ["product_id", "warehouse"])
    log.info("ELT chargement brut : items=%s inventaire=%s", items, inv)
    # Le watermark n'avance qu'APRES le chargement reussi : en cas de panne, le delta sera relu.
    ops.set_watermark("inventory", verify_manifest(ctx.staging_dir, "inventory")["extra"]["max_watermark"])
    return items["rows"] + inv["rows"]


def transform_sql(ctx: RunContext) -> int:
    """Tache 'elt_transform' : transformations SQL (jointures, agregats) executees par le moteur de la base."""
    n = run_sql_file(get_engine("dw"), settings.SQL_DIR / "02_elt_transform.sql")
    log.info("ELT transformation SQL : %d instructions executees", n)
    return n
