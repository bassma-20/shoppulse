"""Contexte d'execution d'un run batch (fenetre temporelle = partition) et decoupage mensuel pour le Backfill."""
from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from . import settings


@dataclass
class RunContext:
    start: str                 # 'YYYY-MM-DD' (inclus)
    end: str                   # 'YYYY-MM-DD' (inclus)
    force: bool = False        # True = ignorer le ledger et tout rejouer
    tag: str = ""              # suffixe optionnel de run_key (demos/tests)

    @property
    def run_key(self) -> str:
        return f"batch_{self.start}_{self.end}" + (f"_{self.tag}" if self.tag else "")

    @property
    def end_exclusive(self) -> str:
        return (date.fromisoformat(self.end) + timedelta(days=1)).isoformat()

    @property
    def staging_dir(self) -> Path:
        d = settings.STAGING_DIR / re.sub(r"[^A-Za-z0-9_.-]", "_", self.run_key)
        d.mkdir(parents=True, exist_ok=True)
        return d


def make_context(start: str | None = None, end: str | None = None, force: bool = False, tag: str = "") -> RunContext:
    start, end = start or settings.DEFAULT_START, end or settings.DEFAULT_END
    if date.fromisoformat(start) > date.fromisoformat(end):
        raise ValueError(f"start ({start}) doit etre <= end ({end})")
    return RunContext(start=start, end=end, force=force, tag=tag)


def month_windows(start: str, end: str) -> list[tuple[str, str]]:
    """Decoupe [start, end] en fenetres mensuelles (bornes clippees) : les partitions du Backfill."""
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    out, cur = [], date(s.year, s.month, 1)
    while cur <= e:
        last = date(cur.year, cur.month, calendar.monthrange(cur.year, cur.month)[1])
        out.append((max(cur, s).isoformat(), min(last, e).isoformat()))
        cur = last + timedelta(days=1)
    return out


def in_window(series, ctx: RunContext):
    """Masque booleen : timestamps ISO (texte) dans [start, end]."""
    return series.notna() & (series >= ctx.start) & (series < ctx.end_exclusive)
