import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from common import LEVEL_COLOR, feed, flow_store, kpi_row, q, setup  # noqa: E402
from shoppulse import settings  # noqa: E402

setup("Logs & supervision", "Evenements du moteur ShopFlow, du pipeline ShopPulse et fichiers de log", "list")
flow_ev = pd.DataFrame(flow_store().list_events(limit=500))
kpi_row([{"label": lvl, "value": int((flow_ev["level"] == lvl).sum()) if len(flow_ev) else 0, "fmt": "int", "sub": "evenements ShopFlow (500 derniers)", "accent": c}
         for lvl, c in LEVEL_COLOR.items()], height=130)
t1, t2, t3 = st.tabs(["Moteur ShopFlow", "Pipeline ShopPulse", "Fichiers de log"])
lv, tx = st.columns([2, 3])
levels = lv.multiselect("Niveaux", ["INFO", "WARNING", "ERROR"], default=["INFO", "WARNING", "ERROR"])
needle = tx.text_input("Filtrer (texte, tache, run)", "")


def show(df: pd.DataFrame):
    if len(df):
        df = df[df["level"].isin(levels)]
        if needle:
            df = df[df.astype(str).apply(lambda s: s.str.contains(needle, case=False)).any(axis=1)]
    st.dataframe(df, width="stretch", height=420, hide_index=True)


with t1:
    if len(flow_ev):
        with st.expander("Timeline animee (10 derniers)", expanded=True):
            feed(flow_ev.to_dict("records"), 10)
    show(flow_ev.drop(columns=["event_id"], errors="ignore"))
with t2:
    show(q("SELECT ts, level, component, run_key, task, message FROM ops_events ORDER BY ts DESC LIMIT 500"))
with t3:
    name = st.radio("Fichier", ["shoppulse.log", "shopflow.log"], horizontal=True)
    f = settings.LOG_DIR / name
    st.code("".join(open(f, encoding="utf-8").readlines()[-60:]) if f.exists() else "Pas encore de fichier.", language="text")
