"""Verification automatique des fichiers Olist : presence, colonnes, volumes et couverture referentielle.

Important : les CSV ayant ete tronques INDEPENDAMMENT (~10 000 lignes chacun), beaucoup de cles
etrangeres peuvent ne pas se retrouver d'un fichier a l'autre. Ce rapport mesure cette couverture :
le pipeline reste fonctionnel (LEFT JOIN, pas de FK), mais les jointures seront plus ou moins creuses.
"""
from __future__ import annotations

import difflib

import pandas as pd

from . import settings
from .contracts import all_datasets, contract_columns, get_contract
from .logger import get_logger

log = get_logger("data_check")

# (dataset enfant, colonne, dataset parent, colonne parent)
REFERENCES = [
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
    ("order_items", "seller_id", "sellers", "seller_id"),
    ("reviews", "order_id", "orders", "order_id"),
    ("payments", "order_id", "orders", "order_id"),
    ("customers", "customer_zip_code_prefix", "geolocation", "geolocation_zip_code_prefix"),
]


def _read_cols(dataset: str, cols: list[str]) -> pd.Series | pd.DataFrame:
    c = get_contract(dataset)
    path = settings.RAW_DIR / c["file"]
    if c.get("source") == "flat":
        from .ingestion import flat_ingest
        df = flat_ingest.read_flat() if flat_ingest.flat_path().exists() else flat_ingest.read_raw_csv_payments_df()
        return df[cols]
    return pd.read_csv(path, usecols=cols, dtype=str, keep_default_na=False, encoding="utf-8-sig")


def check_files(verbose: bool = True) -> dict:
    """Retourne {"datasets": {...}, "coverage": [...], "blocking": [...], "warnings": [...]}."""
    out = {"datasets": {}, "coverage": [], "blocking": [], "warnings": []}
    present_csv = [p.name for p in settings.RAW_DIR.glob("*.csv")] if settings.RAW_DIR.exists() else []
    for ds in all_datasets():
        c = get_contract(ds)
        if "file" not in c:
            continue   # API / SQL / stream : pas de fichier
        path = settings.RAW_DIR / c["file"]
        if c.get("source") == "flat" and not path.exists():
            src_csv = settings.RAW_DIR / "olist_order_payments_dataset.csv"
            if src_csv.exists():
                cols = [col for col in contract_columns(ds) if col not in pd.read_csv(src_csv, nrows=0).columns]
                if cols:
                    out["blocking"].append(f"{ds}: olist_order_payments_dataset.csv n'a pas les colonnes {cols}")
                else:
                    out["datasets"][ds] = {"file": "olist_order_payments_dataset.csv (fichier plat a generer)",
                                           "rows": sum(1 for _ in open(src_csv, "rb")) - 1, "missing_columns": [], "extra_columns": []}
                    out["warnings"].append("fichier plat absent : il sera genere automatiquement (python -m shoppulse make-flat)")
                continue
        if not path.exists():
            hint = difflib.get_close_matches(c["file"], present_csv, n=1, cutoff=0.5)
            msg = f"{ds}: fichier absent ({path})" + (f" - fichier proche trouve : {hint[0]} (corrigez 'file' dans le contrat ?)" if hint else "")
            (out["warnings"] if c.get("source") == "flat" else out["blocking"]).append(msg)
            continue
        if c.get("source") == "flat":
            out["datasets"][ds] = {"file": c["file"], "rows": sum(1 for _ in open(path, "rb")), "missing_columns": [], "extra_columns": []}
            continue
        header = pd.read_csv(path, nrows=0, encoding="utf-8-sig").columns.tolist()
        missing = [col for col in contract_columns(ds) if col not in header]
        extra = [col for col in header if col not in contract_columns(ds)]
        rows = sum(1 for _ in open(path, "rb")) - 1
        out["datasets"][ds] = {"file": c["file"], "rows": rows, "missing_columns": missing, "extra_columns": extra}
        if missing:
            out["blocking"].append(f"{ds}: colonnes manquantes {missing} (colonnes du fichier : {header})")
        if extra:
            out["warnings"].append(f"{ds}: colonnes ignorees {extra}")

    ok_ds = {d for d, i in out["datasets"].items() if not i["missing_columns"]}
    for child, ccol, parent, pcol in REFERENCES:
        if child in ok_ds and parent in ok_ds:
            ch = _read_cols(child, [ccol])[ccol].dropna().unique()
            pa = set(_read_cols(parent, [pcol])[pcol].dropna().unique())
            cov = sum(1 for v in ch if v in pa) / max(len(ch), 1)
            out["coverage"].append({"child": f"{child}.{ccol}", "parent": f"{parent}.{pcol}", "coverage": round(cov, 3)})
            if cov < 0.5:
                out["warnings"].append(f"couverture faible {child}.{ccol} -> {parent}.{pcol} : {cov:.0%} "
                                       f"(fichiers tronques independamment ? les jointures seront creuses)")
    if verbose:
        print(f"\nDossier de donnees : {settings.RAW_DIR}\n")
        for ds, i in out["datasets"].items():
            flag = "OK " if not i["missing_columns"] else "KO "
            print(f"  [{flag}] {ds:<12} {i['file']:<42} {i['rows']:>8} lignes")
        print("\nCouverture referentielle (% des cles enfant retrouvees dans le parent) :")
        for c in out["coverage"]:
            print(f"  {c['child']:<38} -> {c['parent']:<38} {c['coverage']:.0%}")
        for w in out["warnings"]:
            print("  [AVERTISSEMENT]", w)
        for b in out["blocking"]:
            print("  [BLOQUANT]", b)
        print("\nResultat :", "ECHEC" if out["blocking"] else "OK - les donnees sont exploitables")
    return out
