"""Zone de staging : ecriture (producteur) et lecture verifiee (consommateur) entre taches decouplees."""
from __future__ import annotations

import pandas as pd

from . import settings
from .context import RunContext
from .contracts import apply_types, verify_manifest, write_manifest
from .logger import get_logger
from .ops import record_dq

log = get_logger("staging")


def stage_dataset(ctx: RunContext, dataset: str, valid: pd.DataFrame, rejects: pd.DataFrame,
                  report: dict, producer: str, extra: dict | None = None) -> dict:
    """Ecrit le dataset valide + son manifeste, met les rejets en quarantaine, enregistre la qualite."""
    path = ctx.staging_dir / f"{dataset}.csv"
    valid.to_csv(path, index=False, encoding="utf-8")
    manifest = write_manifest(ctx.staging_dir, dataset, producer=producer, run_key=ctx.run_key,
                              rows=len(valid), columns=list(valid.columns), rejected=len(rejects), extra=extra)
    if len(rejects):
        qdir = settings.QUARANTINE_DIR / ctx.staging_dir.name
        qdir.mkdir(parents=True, exist_ok=True)
        rejects.to_csv(qdir / f"{dataset}_rejects.csv", index=False, encoding="utf-8")
        log.warning("%s : %d lignes en quarantaine (%s)", dataset, len(rejects), report.get("reasons"))
    record_dq(ctx.run_key, report)
    log.info("%s : %d lignes stagees (producteur=%s)", dataset, len(valid), producer)
    return manifest


def read_staging(ctx: RunContext, dataset: str) -> pd.DataFrame:
    """Lit un dataset depuis le staging APRES verification du contrat (manifeste + SHA-256)."""
    verify_manifest(ctx.staging_dir, dataset)
    raw = pd.read_csv(ctx.staging_dir / f"{dataset}.csv", dtype=str, keep_default_na=False,
                      na_values=[""], encoding="utf-8")
    return apply_types(raw, dataset)
