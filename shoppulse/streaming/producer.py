"""Producteur : rejoue les evenements de commandes Olist dans un journal append-only (data/stream/events.jsonl).

Chaque ligne = 1 evenement JSON. Le journal joue le role d'un topic Kafka (sans Kafka) :
le producteur et le consommateur sont deux processus independants.
"""
from __future__ import annotations

import hashlib
import json
import random
import time

from .. import settings
from ..ingestion import csv_ingest, flat_ingest
from ..logger import get_logger

log = get_logger("stream.producer")
EVENT_SOURCES = [("order_created", "order_purchase_timestamp"), ("order_approved", "order_approved_at"),
                 ("order_shipped", "order_delivered_carrier_date"), ("order_delivered", "order_delivered_customer_date")]


def events_path():
    return settings.STREAM_DIR / "events.jsonl"


def build_events() -> list[dict]:
    """Construit TOUS les evenements possibles, tries par date d'evenement (ordre deterministe)."""
    orders, _, _ = csv_ingest.read_validated("orders", enforce_ratio=False)
    try:
        pay, _, _ = flat_ingest.read_validated(enforce_ratio=False)
        paid = pay.groupby("order_id")["payment_value"].sum().round(2).to_dict()
    except FileNotFoundError:
        paid = {}
    events = []
    for r in orders.itertuples(index=False):
        for etype, col in EVENT_SOURCES:
            ts = getattr(r, col)
            if isinstance(ts, str):
                events.append({
                    "event_id": hashlib.sha1(f"{r.order_id}|{etype}".encode()).hexdigest()[:16],
                    "event_type": etype, "order_id": r.order_id, "customer_id": r.customer_id,
                    "event_time": ts, "order_status": r.order_status,
                    "payment_value": paid.get(r.order_id) if etype == "order_created" else None})
    events.sort(key=lambda e: (e["event_time"], e["event_id"]))
    return events


def _existing() -> tuple[set[str], int]:
    path = events_path()
    if not path.exists():
        return set(), 0
    ids, n = set(), 0
    with open(path, "rb") as f:
        for line in f:
            n += 1
            try:
                ids.add(json.loads(line)["event_id"])
            except Exception:
                pass
    return ids, n


def produce(limit: int = 1000, rate: float = 0.0, duplicate_rate: float = 0.0, seed: int = 7) -> int:
    """Emet `limit` NOUVEAUX evenements (ceux deja presents dans le journal sont ignores).
    rate = evenements/seconde (0 = le plus vite possible). duplicate_rate = proportion de doublons emis
    volontairement (at-least-once) pour demontrer l'idempotence du consommateur."""
    settings.ensure_dirs()
    known, seq = _existing()
    new = [e for e in build_events() if e["event_id"] not in known][:limit]
    rng = random.Random(seed)
    sent = 0
    with open(events_path(), "ab") as f:
        for ev in new:
            copies = 2 if rng.random() < duplicate_rate else 1
            for _ in range(copies):
                seq += 1
                f.write((json.dumps({**ev, "seq": seq}, ensure_ascii=False) + "\n").encode("utf-8"))
                f.flush()
                sent += 1
            if rate > 0:
                time.sleep(1.0 / rate)
    log.info("Producteur : %d lignes ecrites dans %s (dont doublons volontaires)", sent, events_path())
    return sent
