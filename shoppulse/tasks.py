"""Taches du pipeline batch et leurs contrats (entrees/sorties). L'ordonnancement est assure par ShopFlow (shoppulse/dags.py)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Callable

from .context import RunContext, in_window
from .contracts import ContractViolation
from .data_check import check_files
from .ingestion import api_ingest, csv_ingest, flat_ingest, sql_ingest
from .logger import get_logger
from .staging import stage_dataset
from .transform import elt, etl

log = get_logger("tasks")
CSV_DATASETS = ["orders", "customers", "geolocation", "order_items", "reviews", "products", "sellers", "translation"]


def check_data(ctx: RunContext) -> int:
    flat_ingest.ensure_flat_file()
    report = check_files(verbose=False)
    if report["blocking"]:
        raise ContractViolation("Fichiers/colonnes invalides : " + " | ".join(report["blocking"]))
    return len(report["datasets"])


def extract_csv(ctx: RunContext) -> int:
    total = 0
    for ds in CSV_DATASETS:
        valid, rejects, report = csv_ingest.read_validated(ds)
        if ds == "orders":          # partition par date d'achat
            valid = valid[in_window(valid["order_purchase_timestamp"], ctx)]
        elif ds == "order_items":   # partition par date limite d'expedition
            valid = valid[in_window(valid["shipping_limit_date"], ctx)]
        stage_dataset(ctx, ds, valid, rejects, report, producer="extract_csv")
        total += len(valid)
    return total


def extract_flat(ctx: RunContext) -> int:
    valid, rejects, report = flat_ingest.read_validated()
    stage_dataset(ctx, "payments", valid, rejects, report, producer="extract_flat")
    return len(valid)


def extract_sql(ctx: RunContext) -> int:
    valid, rejects, report, max_wm = sql_ingest.extract_inventory()
    stage_dataset(ctx, "inventory", valid, rejects, report, producer="extract_sql", extra={"max_watermark": max_wm})
    return len(valid)


def extract_api(ctx: RunContext) -> int:
    start = (date.fromisoformat(ctx.start) - timedelta(days=7)).isoformat()   # marge pour le "dernier taux connu"
    valid, rejects, report = api_ingest.read_validated(start, ctx.end)
    stage_dataset(ctx, "fx_rates", valid, rejects, report, producer="extract_api")
    return len(valid)


@dataclass(frozen=True)
class TaskSpec:
    name: str
    func: Callable[[RunContext], int]
    consumes: tuple = field(default_factory=tuple)   # datasets de staging requis en entree (contrat d'entree)
    produces: tuple = field(default_factory=tuple)   # datasets de staging garantis en sortie (contrat de sortie)
    retries: int = 2                                 # essais supplementaires geres par ShopFlow
    timeout: float = 900.0


TASKS: dict[str, TaskSpec] = {t.name: t for t in [
    TaskSpec("check_data", check_data, retries=0),
    TaskSpec("extract_csv", extract_csv, produces=tuple(CSV_DATASETS)),
    TaskSpec("extract_flat", extract_flat, produces=("payments",)),
    TaskSpec("extract_sql", extract_sql, produces=("inventory",)),
    TaskSpec("extract_api", extract_api, produces=("fx_rates",), retries=0),   # le client API a deja son propre retry
    TaskSpec("etl_transform_load", etl.run_etl,
             consumes=("orders", "customers", "geolocation", "payments", "reviews", "products", "sellers", "translation", "fx_rates")),
    TaskSpec("elt_load_raw", elt.load_raw, consumes=("order_items", "inventory")),
    TaskSpec("elt_transform", elt.transform_sql),
]}
