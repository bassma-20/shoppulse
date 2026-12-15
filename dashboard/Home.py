"""ShopPulse Console - page d'accueil.  Lancement : streamlit run dashboard/Home.py"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from common import PALETTE, area, chart, feed, flow_strip, flow_store, kpi_row, num, q, run_strip, setup  # noqa: E402

setup("ShopPulse Console", "Plateforme Data Engineering e-commerce : Batch, Streaming, ETL/ELT, contrats, resilience et orchestrateur maison ShopFlow", "home")

m = q("SELECT * FROM mart_orders_monthly ORDER BY month")
ev = q("SELECT COUNT(*) AS n FROM dw_stream_events")
inv = q("SELECT alert_level, COUNT(*) AS n FROM mart_inventory_alerts GROUP BY alert_level")
try:
    store = flow_store()
    runs = store.list_runs(limit=200)
    events = store.list_events(limit=12)
except Exception:
    runs, events = [], []
ok = sum(r["state"] == "success" for r in runs)
ko = sum(r["state"] == "failed" for r in runs)
alerts = int(inv[inv["alert_level"] != "OK"]["n"].sum()) if len(inv) else 0

kpi_row([
    {"label": "Commandes", "value": float(m["orders"].sum()) if len(m) else 0, "fmt": "int", "sub": "pipeline batch", "spark": m["orders"].tolist() if len(m) else [], "accent": PALETTE[0]},
    {"label": "CA (BRL)", "value": float(m["revenue_brl"].sum()) if len(m) else 0, "fmt": "int", "sub": "paiements", "spark": m["revenue_brl"].tolist() if len(m) else [], "accent": PALETTE[1]},
    {"label": "Evenements flux", "value": float(num(ev, "n")), "fmt": "int", "sub": "streaming simule", "accent": PALETTE[2]},
    {"label": "Alertes stock", "value": alerts, "fmt": "int", "sub": "LOW + OUT", "accent": PALETTE[3]},
    {"label": "Runs ShopFlow", "value": len(runs), "fmt": "int", "sub": f"{ok} reussis - {ko} en echec", "accent": PALETTE[5]},
])

st.markdown("### Flux de donnees")
flow_strip([("Sources", "CSV - fichier plat - API REST - base SQL", PALETTE[0]),
            ("Staging", "validation de contrat, manifestes SHA-256", PALETTE[1]),
            ("ETL / ELT", "pandas avant chargement, SQL dans la base", PALETTE[2]),
            ("Entrepot", "PostgreSQL : dw_*, mart_*", PALETTE[5]),
            ("Console", "7 pages interactives", PALETTE[6])])
st.caption("Orchestre par ShopFlow : dependances, parallelisme, Retry, Timeout, reprise, backfill et planificateur ecrits from scratch.")

l, r = st.columns([3, 2])
with l:
    st.markdown("### Tendance des commandes")
    if len(m):
        chart(area(m, "month", "orders", color=PALETTE[0], height=300, y_title="Commandes", tooltip=["month", "orders", "revenue_brl"]))
    else:
        st.info("Aucune donnee : lancez un run depuis la page Orchestrateur.")
with r:
    st.markdown("### Activite recente")
    feed(events, 6)
    st.markdown("##### Derniers runs")
    run_strip(runs, 40)

st.markdown("### Navigation")
cols = st.columns(3)
pages = [("pages/1_Batch_et_KPI.py", "Batch & KPI", "Resultats metier, ventes, stock"),
         ("pages/2_Sources.py", "Sources", "CSV, fichier plat, API REST, base SQL"),
         ("pages/3_Streaming.py", "Streaming", "Producteur, consommateur, KPI horaires"),
         ("pages/4_Orchestrateur.py", "Orchestrateur ShopFlow", "DAG, runs, grille, Gantt, planificateur"),
         ("pages/5_Qualite_et_Contrats.py", "Qualite & contrats", "Contrats, manifestes, quarantaine"),
         ("pages/6_Logs.py", "Logs & supervision", "Evenements du moteur et du pipeline")]
for i, (path, label, hint) in enumerate(pages):
    with cols[i % 3]:
        st.page_link(path, label=label)
        st.caption(hint)
st.caption("ShopPulse - projet academique Data Engineering (Bachelor IDBI)")
