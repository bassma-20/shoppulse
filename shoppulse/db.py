"""Acces aux bases (PostgreSQL en production, SQLite accepte pour les tests) + UPSERT generique."""
from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import MetaData, Table, create_engine, text
from sqlalchemy.engine import Connection, Engine

from . import settings

_ENGINES: dict[str, Engine] = {}
_TABLES: dict[tuple[str, str], Table] = {}


def now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def get_engine(kind: str = "dw") -> Engine:
    """kind = 'dw' (entrepot) ou 'source' (base operationnelle simulee)."""
    url = settings.WAREHOUSE_DB_URL if kind == "dw" else settings.SOURCE_DB_URL
    if url not in _ENGINES:
        kwargs: dict = {"future": True, "pool_pre_ping": True}
        if url.startswith("sqlite"):
            kwargs["connect_args"] = {"timeout": 30, "check_same_thread": False}
        _ENGINES[url] = create_engine(url, **kwargs)
    return _ENGINES[url]


def run_sql_file(engine: Engine, path: Path | str) -> int:
    """Execute un script SQL dont les instructions sont separees par des lignes '-- @@'.
    Tout est execute dans UNE transaction (tout ou rien)."""
    raw = Path(path).read_text(encoding="utf-8")
    chunks = re.split(r"^\s*--\s*@@.*$", raw, flags=re.M)
    statements = []
    for chunk in chunks:
        code = "\n".join(l for l in chunk.splitlines() if not l.strip().startswith("--")).strip()
        if code:
            statements.append(code)
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
    return len(statements)


def _reflect(engine: Engine, table: str) -> Table:
    key = (str(engine.url), table)
    if key not in _TABLES:
        _TABLES[key] = Table(table, MetaData(), autoload_with=engine)
    return _TABLES[key]


def _records(df: pd.DataFrame) -> list[dict]:
    clean = df.astype(object).where(pd.notnull(df), None)
    return clean.to_dict("records")


def table_count(engine: Engine | Connection, table: str) -> int:
    if isinstance(engine, Engine):
        with engine.connect() as c:
            return int(c.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one())
    return int(engine.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one())


def upsert_df(engine: Engine, table: str, df: pd.DataFrame, keys: list[str], *,
              conn: Connection | None = None, add_loaded_at: bool = True, chunk: int = 2000) -> dict:
    """UPSERT (INSERT ... ON CONFLICT (keys) DO UPDATE) d'un DataFrame.

    - Idempotent : rejouer le meme DataFrame ne cree aucun doublon.
    - Si `conn` est fourni, l'operation participe a la transaction de l'appelant.
    - Retourne {"rows", "inserted", "updated"}.
    """
    if df is None or df.empty:
        return {"rows": 0, "inserted": 0, "updated": 0}
    df = df.drop_duplicates(subset=keys, keep="last").copy()
    if add_loaded_at and "loaded_at" not in df.columns:
        df["loaded_at"] = now_iso()
    cols = list(df.columns)
    update_cols = [c for c in cols if c not in keys]
    tbl = _reflect(engine, table)

    if engine.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert as dialect_insert
    else:
        from sqlalchemy.dialects.sqlite import insert as dialect_insert

    def _do(c: Connection) -> dict:
        before = table_count(c, table)
        stmt = dialect_insert(tbl)
        if update_cols:
            stmt = stmt.on_conflict_do_update(index_elements=keys,
                                              set_={k: stmt.excluded[k] for k in update_cols})
        else:
            stmt = stmt.on_conflict_do_nothing(index_elements=keys)
        records = _records(df)
        for i in range(0, len(records), chunk):
            c.execute(stmt, records[i:i + chunk])
        after = table_count(c, table)
        inserted = after - before
        return {"rows": len(df), "inserted": inserted, "updated": len(df) - inserted}

    if conn is not None:
        return _do(conn)
    with engine.begin() as c:
        return _do(c)


def read_sql(engine: Engine, sql: str, params: dict | None = None) -> pd.DataFrame:
    with engine.connect() as c:
        return pd.read_sql(text(sql), c, params=params or {})
