import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import streamlit as st  # noqa: E402

from common import PALETTE, api_call, area, bars, chart, flow_store, kpi_row, num, q, setup  # noqa: E402
from shoppulse import settings  # noqa: E402

health = setup("Sources d'ingestion", "CSV, fichier plat, API REST et base SQL : volumes, qualite et pilotage", "db")
runs = flow_store().list_runs("shoppulse_batch", 1)
key = ("batch_" + runs[0]["run_id"].split("__", 1)[1]) if runs else ""
dq = q("SELECT dataset, rows_in, rows_valid, rows_rejected FROM ops_dq_results WHERE run_key = :k", k=key)
src_of = {"orders": "CSV", "customers": "CSV", "geolocation": "CSV", "order_items": "CSV", "reviews": "CSV", "products": "CSV",
          "sellers": "CSV", "translation": "CSV", "payments": "Fichier plat", "fx_rates": "API REST", "inventory": "Base SQL"}
items = []
for (name, hint), acc in zip([("CSV", "8 fichiers Olist"), ("Fichier plat", "paiements, largeur fixe"), ("API REST", "taux BRL -> EUR"), ("Base SQL", "stock, incremental")],
                             [PALETTE[0], PALETTE[1], PALETTE[2], PALETTE[3]]):
    sub = dq[dq["dataset"].map(src_of) == name] if len(dq) else dq
    items.append({"label": name, "value": float(sub["rows_valid"].sum()) if len(sub) else 0, "fmt": "int" if len(sub) else "text", "text": "-",
                  "sub": f"{hint} - {int(sub['rows_rejected'].sum()) if len(sub) else 0} rejetees", "accent": acc})
kpi_row(items)
st.caption(f"Dernier run batch : {key or 'aucun'}")

t1, t2, t3, t4 = st.tabs(["Vue d'ensemble", "API REST", "Base SQL", "Fichier plat"])
with t1:
    if len(dq):
        chart(bars(dq, "rows_valid", "dataset", horizontal=True, color=PALETTE[2], color2=PALETTE[1], title="Lignes valides par dataset",
                   height=32 * len(dq) + 50, tooltip=["dataset", "rows_in", "rows_valid", "rows_rejected"]))
    else:
        st.info("Aucun run : lancez le batch.")
with t2:
    st.caption(f"Appels recus : {health['calls'] if health else 'API hors ligne'} - mode de panne : {health['fault'] if health else '-'}")
    k = st.columns(4)
    for btn, label, body in ((k[0], "Normal", {"mode": "off"}), (k[1], "2 pannes 503", {"mode": "fail_n", "n": 2}),
                             (k[2], "Lente (4 s)", {"mode": "slow", "seconds": 4}), (k[3], "Hors service", {"mode": "fail_always"})):
        if btn.button(label, key=f"f_{label}", width="stretch"):
            api_call("POST", "/api/v1/_admin/fault", json=body); st.rerun()
    d1, d2 = st.columns(2)
    s_d, e_d = d1.text_input("Du", "2017-01-01"), d2.text_input("Au", "2017-01-31")
    if st.button("Appeler l'API (Timeout + Retry avec backoff)", type="primary"):
        from shoppulse.ingestion.api_ingest import fetch_fx_rates
        try:
            with st.spinner("Appel..."):
                st.session_state["fx"] = fetch_fx_rates(s_d, e_d)
        except Exception as exc:
            st.error(f"Echec apres les tentatives : {type(exc).__name__}")
    if "fx" in st.session_state:
        chart(area(st.session_state["fx"].assign(rate_date=lambda d: d["rate_date"].astype(str).str[:10]), "rate_date", "rate", color=PALETTE[1],
                   title="Taux BRL -> EUR (API REST)", height=260, y_title="BRL -> EUR", tooltip=["rate_date", "rate"]))
with t3:
    wm = q("SELECT watermark FROM ops_watermarks WHERE source = 'inventory'")
    st.markdown(f"**Watermark actuel** : `{num(wm, 'watermark', 'aucun')}` - le prochain run ne lit que les lignes plus recentes.")
    if st.button("Simuler 5 modifications dans la base source"):
        from shoppulse.ingestion.sql_ingest import touch_source
        touch_source(5); st.success("5 lignes modifiees : le prochain batch lira ce delta et fera un UPSERT.")
    st.dataframe(q("SELECT * FROM stg_inventory ORDER BY last_updated DESC LIMIT 15"), width="stretch")
with t4:
    fp = settings.RAW_DIR / "flat" / "payments_flat.txt"
    st.caption("Positions fixes : order_id 0-32 | sequence 32-35 | type 35-50 | echeances 50-53 | valeur 53-65")
    st.code("".join(open(fp, encoding="utf-8").readlines()[:8]) if fp.exists() else "Fichier absent : python -m shoppulse make-flat", language="text")
