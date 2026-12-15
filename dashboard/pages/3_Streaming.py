import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import streamlit as st  # noqa: E402

from common import PALETTE, area, chart, kpi_row, num, q, setup  # noqa: E402
from shoppulse import settings  # noqa: E402
from shoppulse.streaming import consumer, producer  # noqa: E402

setup("Streaming temps reel (simule)", "Producteur -> journal JSONL -> consommateur en micro-lots (offset + UPSERT dans une seule transaction)", "bolt")
cc = st.columns(5)
n_ev = cc[0].number_input("Evenements", 50, 5000, 300, step=50)
dup = cc[1].slider("Doublons volontaires", 0.0, 0.3, 0.05, 0.01)
crash = cc[2].checkbox("Panne du consommateur (lot 2)")
live = cc[3].toggle("Direct (3 s)", value=False)
if live:
    st.markdown('<span class="live"><i></i>EN DIRECT</span>', unsafe_allow_html=True)
b = st.columns(4)
if b[0].button("Produire", width="stretch", type="primary"):
    st.toast(f"{producer.produce(int(n_ev), 0, dup)} lignes ecrites dans le journal")
if b[1].button("Consommer", width="stretch"):
    from shoppulse.resilience import SimulatedCrash
    try:
        st.toast(f"Consomme : {consumer.consume(100, 1.0, 0.1, crash_in_batch=2 if crash else None)}")
    except SimulatedCrash as exc:
        st.error(f"{exc} -> relancez 'Consommer' : reprise a l'offset, sans perte ni doublon")
if b[2].button("Reinitialiser", width="stretch"):
    consumer.reset_stream(); st.toast("Flux remis a zero")


def render():
    ev = q("SELECT COUNT(*) AS n, MAX(seq) AS s FROM dw_stream_events")
    off = q("SELECT byte_pos FROM ops_stream_offsets WHERE consumer = 'dw_loader'")
    path = producer.events_path()
    lag = (path.stat().st_size if path.exists() else 0) - int(num(off, "byte_pos"))
    dead = settings.QUARANTINE_DIR / "stream_dead_letter.jsonl"
    nb_dead = sum(1 for _ in open(dead, "rb")) if dead.exists() else 0
    kpi_row([
        {"label": "Evenements traites", "value": float(num(ev, "n")), "fmt": "int", "sub": "uniques (dedoublonnes)", "accent": PALETTE[0]},
        {"label": "Dernier seq", "value": float(num(ev, "s")), "fmt": "int", "sub": "offset logique", "accent": PALETTE[1]},
        {"label": "Retard consommateur", "value": float(max(lag, 0)), "fmt": "int", "suffix": " o", "sub": "journal - offset", "accent": PALETTE[3]},
        {"label": "Dead-letter", "value": nb_dead, "fmt": "int", "sub": "evenements rejetes", "accent": PALETTE[4]},
    ])
    k = q("SELECT window_hour, event_type, events FROM dw_stream_kpi_hourly ORDER BY window_hour")
    if len(k):
        chart(area(k, "window_hour", "events", color_field="event_type", title="Evenements par heure et par type", height=300,
                   y_title="Evenements", tooltip=["window_hour", "event_type", "events"]))
    st.dataframe(q("SELECT seq, event_type, order_id, event_time, order_status, payment_value FROM dw_stream_events ORDER BY seq DESC LIMIT 15"), width="stretch")


(st.fragment(run_every=3)(render) if live else render)()
