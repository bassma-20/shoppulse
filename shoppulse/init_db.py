"""Creation des bases (PostgreSQL) et des tables."""
from __future__ import annotations

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

from . import settings
from .db import get_engine, run_sql_file
from .logger import get_logger

log = get_logger("init_db")


def _ensure_database(url: str) -> None:
    """Cree la base PostgreSQL si elle n'existe pas (connexion a la base 'postgres')."""
    u = make_url(url)
    if not u.drivername.startswith("postgresql"):
        return
    admin = create_engine(u.set(database="postgres"), isolation_level="AUTOCOMMIT")
    with admin.connect() as c:
        exists = c.execute(text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": u.database}).first()
        if not exists:
            c.execute(text(f'CREATE DATABASE "{u.database}"'))
            log.info("Base creee : %s", u.database)
    admin.dispose()


def init(reset: bool = False) -> None:
    settings.ensure_dirs()
    for url in (settings.SOURCE_DB_URL, settings.WAREHOUSE_DB_URL):
        _ensure_database(url)
    try:
        from shopflow import store as _fs
        _fs._STORES.clear()   # les tables shopflow_* sont recreees apres un reset
    except ImportError:
        pass
    for kind, script in (("source", "00_create_source_db.sql"), ("dw", "01_create_warehouse.sql")):
        eng = get_engine(kind)
        if reset:
            insp = inspect(eng)
            with eng.begin() as c:
                for t in insp.get_table_names():
                    c.execute(text(f'DROP TABLE IF EXISTS "{t}"'))
            log.warning("Tables supprimees dans la base '%s' (reset)", kind)
        n = run_sql_file(eng, settings.SQL_DIR / script)
        log.info("%s : %d instructions DDL executees", script, n)
