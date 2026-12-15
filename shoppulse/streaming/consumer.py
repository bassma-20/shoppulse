"""Consommateur en micro-lots : lit le journal depuis son offset, valide, UPSERT, recalcule les KPI.

Garantie "effet exactement une fois" : l'UPSERT des evenements ET l'avancement de l'offset sont dans
UNE transaction. Panne avant commit -> rollback complet -> le lot est relu au redemarrage, sans doublon.
"""
from __future__ import annotations

import json
import time

import pandas as pd
from sqlalchemy import text

from .. import ops, settings
from ..contracts import contract_columns, validate_dataframe
from ..db import get_engine, now_iso, upsert_df
from ..logger import get_logger
from ..resilience import SimulatedCrash
from .producer import events_path

log = get_logger("stream.consumer")
CONSUMER = "dw_loader"


def get_offset(consumer: str = CONSUMER) -> tuple[int, int]:
    with get_engine().connect() as c:
        row = c.execute(text("SELECT byte_pos, last_seq FROM ops_stream_offsets WHERE consumer = :c"),
                        {"c": consumer}).first()
    return (int(row[0]), int(row[1])) if row else (0, 0)


def _read_lines(pos: int, max_lines: int) -> tuple[list[bytes], int]:
    """Lit au plus max_lines lignes COMPLETES (terminees par \\n) a partir de l'octet pos."""
    path = events_path()
    if not path.exists():
        return [], pos
    lines, new_pos = [], pos
    with open(path, "rb") as f:
        f.seek(pos)
        while len(lines) < max_lines:
            line = f.readline()
            if not line or not line.endswith(b"\n"):   # fin de fichier ou ligne en cours d'ecriture
                break
            lines.append(line)
            new_pos += len(line)
    return lines, new_pos


def _dead_letter(items: list) -> None:
    if items:
        with open(settings.QUARANTINE_DIR / "stream_dead_letter.jsonl", "a", encoding="utf-8") as f:
            for it in items:
                f.write(json.dumps(it, ensure_ascii=False, default=str) + "\n")


def _refresh_kpis(conn, hours: list[str]) -> None:
    """Recalcule (DELETE + INSERT...SELECT) les fenetres horaires touchees : idempotent, contrairement a un cumul."""
    params = {f"h{i}": h for i, h in enumerate(hours)}
    ph = ", ".join(f":h{i}" for i in range(len(hours)))
    conn.execute(text(f"DELETE FROM dw_stream_kpi_hourly WHERE window_hour IN ({ph})"), params)
    conn.execute(text(
        "INSERT INTO dw_stream_kpi_hourly (window_hour, event_type, events, revenue, loaded_at) "
        "SELECT substr(event_time, 1, 13), event_type, COUNT(*), COALESCE(SUM(payment_value), 0), :now "
        f"FROM dw_stream_events WHERE substr(event_time, 1, 13) IN ({ph}) "
        "GROUP BY substr(event_time, 1, 13), event_type"), {**params, "now": now_iso()})


def process_batch(lines: list[bytes]) -> tuple[pd.DataFrame, dict]:
    parsed, dead = [], []
    for raw in lines:
        try:
            parsed.append(json.loads(raw))
        except json.JSONDecodeError:
            dead.append({"raw": raw.decode("utf-8", "replace"), "reason": "json_invalide"})
    stats = {"read": len(lines), "duplicates": 0, "rejected": len(dead)}
    if not parsed:
        _dead_letter(dead)
        return pd.DataFrame(columns=contract_columns("order_events")), stats
    df = pd.DataFrame(parsed).reindex(columns=contract_columns("order_events"))
    before = len(df)
    df = df.drop_duplicates("event_id", keep="first")   # doublons dans le meme lot
    stats["duplicates"] = before - len(df)
    valid, rejects, _ = validate_dataframe(df, "order_events", enforce_ratio=False)
    if len(rejects):
        dead += rejects.to_dict("records")
        stats["rejected"] += len(rejects)
    _dead_letter(dead)
    return valid, stats


def consume(batch_size: int = 100, idle_timeout: float | None = 3.0, poll: float = 0.2,
            crash_in_batch: int | None = None, consumer: str = CONSUMER) -> dict:
    """Boucle de consommation. idle_timeout = arret apres N secondes sans nouvel evenement (None = infini).
    crash_in_batch = panne simulee DANS la transaction du lot n (avant commit)."""
    settings.ensure_dirs()
    eng = get_engine()
    pos, last_seq = get_offset(consumer)
    totals = {"batches": 0, "events": 0, "duplicates": 0, "rejected": 0, "start_offset": pos}
    last_data = time.time()
    while True:
        lines, new_pos = _read_lines(pos, batch_size)
        if not lines:
            if idle_timeout is not None and time.time() - last_data > idle_timeout:
                break
            time.sleep(poll)
            continue
        last_data = time.time()
        valid, stats = process_batch(lines)
        hours = sorted({t[:13] for t in valid["event_time"]}) if len(valid) else []
        with eng.begin() as conn:                                           # --- transaction atomique ---
            upsert_df(eng, "dw_stream_events", valid, ["event_id"], conn=conn)
            if hours:
                _refresh_kpis(conn, hours)
            seq_max = max([last_seq] + [int(s) for s in valid["seq"].dropna()])
            upsert_df(eng, "ops_stream_offsets", pd.DataFrame([{"consumer": consumer, "byte_pos": new_pos,
                                                                "last_seq": seq_max}]), ["consumer"], conn=conn)
            if crash_in_batch is not None and totals["batches"] + 1 == crash_in_batch:
                raise SimulatedCrash(f"Panne simulee du consommateur dans le lot {crash_in_batch} (avant COMMIT)")
        pos, last_seq = new_pos, seq_max
        totals["batches"] += 1
        totals["events"] += len(valid)
        totals["duplicates"] += stats["duplicates"]
        totals["rejected"] += stats["rejected"]
        log.info("Lot %d : %d evenements valides, %d doublons, %d rejetes, offset=%d",
                 totals["batches"], len(valid), stats["duplicates"], stats["rejected"], pos)
    totals["end_offset"] = pos
    ops.log_event("INFO", "stream", f"consommateur termine : {totals}")
    return totals


def reset_stream() -> None:
    """Remet le streaming a zero (journal, offset, tables) : pour les demos et les tests."""
    if events_path().exists():
        events_path().unlink()
    with get_engine().begin() as c:
        for t in ("dw_stream_events", "dw_stream_kpi_hourly", "ops_stream_offsets"):
            c.execute(text(f"DELETE FROM {t}"))
