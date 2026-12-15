"""Exigence 2 : streaming simule (producteur/consommateur), pannes, doublons, idempotence."""
import pytest

from shoppulse.db import get_engine, read_sql, table_count
from shoppulse.resilience import SimulatedCrash
from shoppulse.streaming import consumer, producer


def _count():
    return table_count(get_engine(), "dw_stream_events")


def test_stream_end_to_end_with_duplicates():
    consumer.reset_stream()
    sent = producer.produce(limit=200, duplicate_rate=0.1)
    assert sent > 200                                           # des doublons ont ete emis
    res = consumer.consume(batch_size=50, idle_timeout=0.3, poll=0.05)
    assert _count() == 200                                      # dedoublonnes
    assert res["duplicates"] + 200 == sent or res["events"] <= 200
    kpi = read_sql(get_engine(), "SELECT SUM(events) AS n FROM dw_stream_kpi_hourly")
    assert int(kpi["n"].iloc[0]) == 200


def test_consumer_crash_before_commit_then_resume_no_loss_no_duplicates():
    consumer.reset_stream()
    producer.produce(limit=300)
    with pytest.raises(SimulatedCrash):
        consumer.consume(batch_size=50, idle_timeout=0.2, poll=0.05, crash_in_batch=3)
    assert _count() == 100                                      # lots 1-2 commites, lot 3 annule (rollback)
    consumer.consume(batch_size=50, idle_timeout=0.2, poll=0.05)
    assert _count() == 300
    assert read_sql(get_engine(), "SELECT COUNT(DISTINCT event_id) AS n FROM dw_stream_events")["n"].iloc[0] == 300


def test_consumer_rerun_is_idempotent_and_dead_letter():
    consumer.reset_stream()
    producer.produce(limit=60)
    with open(producer.events_path(), "ab") as f:
        f.write(b"ceci n'est pas du json\n")
        f.write(b'{"event_id": "x", "seq": 9999, "event_type": "inconnu", "order_id": "o", "event_time": "2017-01-01 00:00:00"}\n')
    r = consumer.consume(batch_size=100, idle_timeout=0.2, poll=0.05)
    assert r["rejected"] == 2 and _count() == 60
    again = consumer.consume(batch_size=100, idle_timeout=0.2, poll=0.05)
    assert again["events"] == 0 and _count() == 60


def test_producer_is_resumable():
    consumer.reset_stream()
    producer.produce(limit=40)
    producer.produce(limit=40)       # emet les 40 suivants, pas les memes
    ids, n = producer._existing()
    assert len(ids) == 80 and n == 80
