"""Socle visuel de la console ShopPulse : theme, animations, composants, graphiques, acces donnees.

Tout ce fichier est du FRONTEND : aucune logique metier (le backend ShopFlow / ShopPulse n'est pas modifie).
"""
import json
import sys
from datetime import datetime
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import altair as alt  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
import streamlit as st  # noqa: E402
import streamlit.components.v1 as components  # noqa: E402

from shoppulse import settings  # noqa: E402
from shoppulse.db import get_engine, read_sql  # noqa: E402

PALETTE = ["#6366f1", "#22d3ee", "#34d399", "#fbbf24", "#f87171", "#a78bfa", "#f472b6"]
STATE_COLOR = {"success": "#16a34a", "failed": "#dc2626", "running": "#f59e0b", "up_for_retry": "#fb923c",
               "upstream_failed": "#a16207", "queued": "#64748b", "skipped": "#0ea5e9"}
LEVEL_COLOR = {"INFO": "#22d3ee", "WARNING": "#fbbf24", "ERROR": "#f87171"}

# ====================================================================== CSS (animations, survols, glassmorphism)
CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;600&display=swap');
:root {--bg:#0a0f1f; --surface:rgba(19,26,46,.72); --border:#232c4d; --accent:#6366f1; --accent2:#22d3ee; --muted:#94a3b8;}
html, body, .stApp, [class*="st-"], button, input, textarea {font-family:'Inter',system-ui,-apple-system,'Segoe UI',sans-serif;}
code, pre, [data-testid="stCode"] * {font-family:'JetBrains Mono',ui-monospace,monospace !important;}
.stApp {background:
   radial-gradient(1100px 520px at 8% -8%, #1d2557 0%, transparent 60%),
   radial-gradient(900px 480px at 100% 0%, #0a3d4d 0%, transparent 55%),
   radial-gradient(700px 400px at 50% 110%, #2a1450 0%, transparent 60%), var(--bg);
   background-attachment: fixed;}
#MainMenu, footer, header[data-testid="stHeader"] {background:transparent; visibility:hidden; height:0}
.block-container {padding-top:1.1rem; max-width:1440px; animation:pageIn .65s cubic-bezier(.2,.8,.2,1) both}
@keyframes pageIn {from {opacity:0; transform:translateY(14px)} to {opacity:1; transform:none}}
@keyframes rise {from {opacity:0; transform:translateY(18px) scale(.985)} to {opacity:1; transform:none}}
@keyframes gradShift {0% {background-position:0% 50%} 50% {background-position:100% 50%} 100% {background-position:0% 50%}}
@keyframes floaty {0%,100% {transform:translate(0,0)} 50% {transform:translate(-18px,16px)}}
@keyframes shine {0% {transform:translateX(-120%)} 55%,100% {transform:translateX(120%)}}
@keyframes pulse {0% {box-shadow:0 0 0 0 currentColor} 70% {box-shadow:0 0 0 7px transparent} 100% {box-shadow:0 0 0 0 transparent}}
@keyframes pop {from {opacity:0; transform:scale(.3)} to {opacity:1; transform:scale(1)}}
@keyframes slideIn {from {opacity:0; transform:translateX(-14px)} to {opacity:1; transform:none}}
@keyframes glowPulse {0%,100% {box-shadow:0 0 0 0 #f59e0b55} 50% {box-shadow:0 0 18px 4px #f59e0b66}}

/* ---------- sidebar ---------- */
[data-testid="stSidebar"] {background:linear-gradient(180deg,#0e1430 0%,#0a0f1f 100%); border-right:1px solid var(--border)}
[data-testid="stSidebarNav"]::before {content:"ShopPulse"; display:block; margin:18px 16px 2px; font-size:1.55rem; font-weight:800;
   letter-spacing:-.02em; background:linear-gradient(90deg,#818cf8,#22d3ee); -webkit-background-clip:text; background-clip:text; color:transparent}
[data-testid="stSidebarNav"]::after {content:"Data Engineering Console"; display:block; margin:0 16px 14px; font-size:.72rem; color:var(--muted);
   text-transform:uppercase; letter-spacing:.14em}
[data-testid="stSidebarNav"] a {border-radius:12px; margin:3px 10px; transition:all .22s ease; border:1px solid transparent}
[data-testid="stSidebarNav"] a:hover {background:#1a2247; transform:translateX(5px); border-color:#2f3a72}
[data-testid="stSidebarNav"] a[aria-current="page"] {background:linear-gradient(90deg,#4f46e5aa,#0891b255); border-color:#4f46e5; font-weight:600}

/* ---------- hero ---------- */
.hero {position:relative; overflow:hidden; border-radius:22px; padding:26px 34px; margin-bottom:12px; color:#fff;
   background:linear-gradient(120deg,#4338ca,#0e7490,#7c3aed,#4338ca); background-size:300% 300%; animation:gradShift 14s ease infinite;
   box-shadow:0 24px 60px -24px #4f46e5aa, inset 0 1px 0 #ffffff33}
.hero::before, .hero::after {content:""; position:absolute; border-radius:50%; filter:blur(44px); opacity:.38; animation:floaty 10s ease-in-out infinite}
.hero::before {width:240px; height:240px; background:#22d3ee; right:-50px; top:-90px}
.hero::after {width:190px; height:190px; background:#f472b6; right:260px; bottom:-100px; animation-delay:-5s}
.hero .shine {position:absolute; inset:0; background:linear-gradient(105deg,transparent 40%,rgba(255,255,255,.2) 50%,transparent 60%); animation:shine 7s ease-in-out infinite}
.hero .in {position:relative; z-index:2; display:flex; align-items:center; gap:18px}
.hero .ico {width:54px; height:54px; border-radius:16px; background:#ffffff26; display:grid; place-items:center; backdrop-filter:blur(6px); border:1px solid #ffffff44}
.hero .ico svg {width:28px; height:28px; stroke:#fff; fill:none; stroke-width:1.8; stroke-linecap:round; stroke-linejoin:round}
.hero h1 {margin:0; font-size:1.95rem; font-weight:800; letter-spacing:-.02em} .hero p {margin:4px 0 0; color:#e0f2fe; font-size:.98rem; max-width:900px}

/* ---------- puces d'etat ---------- */
.chips {display:flex; gap:9px; flex-wrap:wrap; margin:2px 0 16px}
.chip {display:inline-flex; align-items:center; gap:8px; padding:5px 14px; border-radius:999px; font-size:.78rem; font-weight:500;
   background:var(--surface); border:1px solid var(--border); backdrop-filter:blur(6px); animation:slideIn .5s both; transition:transform .2s}
.chip:hover {transform:translateY(-2px)}
.chip .dot {width:8px; height:8px; border-radius:50%; background:currentColor; animation:pulse 2.2s infinite}
.chip.ok {border-color:#16a34a88; color:#86efac} .chip.ko {border-color:#dc262688; color:#fca5a5}

/* ---------- cartes ---------- */
.card {position:relative; background:var(--surface); border:1px solid var(--border); border-radius:16px; padding:16px 18px; height:100%;
   backdrop-filter:blur(8px); transition:transform .25s cubic-bezier(.2,.8,.2,1), box-shadow .25s, border-color .25s; overflow:hidden; animation:rise .6s both}
.card::before {content:""; position:absolute; left:0; right:0; top:0; height:3px; background:linear-gradient(90deg,#6366f1,#22d3ee); opacity:.9}
.card:hover {transform:translateY(-5px); border-color:#4f46e5; box-shadow:0 18px 40px -18px #6366f1cc}
.card .lbl {color:var(--muted); font-size:.72rem; text-transform:uppercase; letter-spacing:.09em; font-weight:600}
.card .val {font-size:1.85rem; font-weight:800; color:#fff; line-height:1.25; letter-spacing:-.02em} .card .sub {color:var(--muted); font-size:.8rem}
.pill {display:inline-block; padding:3px 12px; border-radius:999px; font-size:.76rem; font-weight:600; color:#fff; letter-spacing:.02em}
.pill.running {animation:glowPulse 1.6s infinite}
.live {display:inline-flex; align-items:center; gap:8px; padding:4px 14px; border-radius:999px; background:#7f1d1d55; color:#fca5a5; border:1px solid #dc262699; font-size:.78rem; font-weight:700; letter-spacing:.12em}
.live i {width:9px; height:9px; border-radius:50%; background:#ef4444; animation:pulse 1.4s infinite; color:#ef4444}

/* ---------- widgets Streamlit ---------- */
.stButton > button, [data-testid="stBaseButton-secondary"], [data-testid="stBaseButton-primary"] {border-radius:12px; border:1px solid #2f3a72;
   background:linear-gradient(180deg,#1b2347,#131a33); color:#e5e7eb; font-weight:600; transition:all .22s cubic-bezier(.2,.8,.2,1)}
.stButton > button:hover, [data-testid="stBaseButton-secondary"]:hover {transform:translateY(-3px); border-color:#6366f1; box-shadow:0 12px 26px -10px #6366f1cc; color:#fff}
.stButton > button:active {transform:translateY(0) scale(.98)}
.stButton > button[kind="primary"], [data-testid="stBaseButton-primary"] {background:linear-gradient(120deg,#4f46e5,#0891b2); border-color:#6366f1; color:#fff; box-shadow:0 8px 22px -10px #4f46e5}
.stButton > button[kind="primary"]:hover, [data-testid="stBaseButton-primary"]:hover {filter:brightness(1.12); box-shadow:0 14px 30px -10px #4f46e5}
[data-testid="stPageLink"] a {background:var(--surface); border:1px solid var(--border); border-radius:14px; padding:14px 16px; font-weight:600; transition:all .25s; animation:rise .6s both}
[data-testid="stPageLink"] a:hover {transform:translateY(-4px); border-color:#6366f1; background:linear-gradient(135deg,#1b2350,#0f2a3a); box-shadow:0 16px 34px -16px #6366f1}
.stTabs [data-baseweb="tab-list"] {gap:6px; border-bottom:1px solid var(--border)}
.stTabs [data-baseweb="tab"] {border-radius:10px 10px 0 0; padding:9px 18px; transition:all .2s; font-weight:600}
.stTabs [data-baseweb="tab"]:hover {background:#1a2247; color:#fff}
.stTabs [data-baseweb="tab-highlight"] {background:linear-gradient(90deg,#6366f1,#22d3ee); height:3px; border-radius:3px}
[data-testid="stDataFrame"] {border:1px solid var(--border); border-radius:14px; overflow:hidden; transition:border-color .25s, box-shadow .25s}
[data-testid="stDataFrame"]:hover {border-color:#4f46e5; box-shadow:0 14px 34px -20px #6366f1}
[data-testid="stVegaLiteChart"], [data-testid="stArrowVegaLiteChart"] {background:var(--surface); border:1px solid var(--border); border-radius:16px; padding:12px 14px;
   transition:transform .25s, box-shadow .25s, border-color .25s; animation:rise .7s both}
[data-testid="stVegaLiteChart"]:hover, [data-testid="stArrowVegaLiteChart"]:hover {border-color:#3f4a8a; box-shadow:0 18px 40px -22px #6366f1; transform:translateY(-2px)}
[data-testid="stHorizontalBlock"] > div {animation:rise .65s cubic-bezier(.2,.8,.2,1) both}
[data-testid="stHorizontalBlock"] > div:nth-child(2) {animation-delay:.07s} [data-testid="stHorizontalBlock"] > div:nth-child(3) {animation-delay:.14s}
[data-testid="stHorizontalBlock"] > div:nth-child(4) {animation-delay:.21s} [data-testid="stHorizontalBlock"] > div:nth-child(5) {animation-delay:.28s}
[data-testid="stExpander"] {border:1px solid var(--border); border-radius:14px; background:var(--surface); transition:border-color .2s}
[data-testid="stExpander"]:hover {border-color:#4f46e5}
[data-testid="stAlert"] {border-radius:14px; animation:slideIn .4s both}
[data-baseweb="select"] > div, [data-baseweb="input"] > div {border-radius:12px !important; transition:box-shadow .2s, border-color .2s}
[data-baseweb="select"] > div:hover, [data-baseweb="input"] > div:hover {border-color:#6366f1 !important}
h2, h3 {letter-spacing:-.015em; font-weight:700}
::-webkit-scrollbar {width:9px; height:9px} ::-webkit-scrollbar-thumb {background:#2b3563; border-radius:9px} ::-webkit-scrollbar-thumb:hover {background:#4f46e5}

/* ---------- timeline / bandeau de runs ---------- */
.feed {display:flex; flex-direction:column; gap:8px}
.feed .it {display:flex; gap:12px; align-items:flex-start; padding:9px 12px; border-radius:12px; background:var(--surface); border:1px solid var(--border);
   animation:slideIn .5s both; transition:all .2s}
.feed .it:hover {transform:translateX(6px); border-color:#4f46e5}
.feed .dot {width:10px; height:10px; border-radius:50%; margin-top:5px; flex:none} .feed .t {color:var(--muted); font-size:.72rem} .feed .m {font-size:.84rem}
.sq {display:inline-block; width:18px; height:18px; border-radius:5px; margin:2px; animation:pop .45s both; transition:transform .15s; cursor:default}
.sq:hover {transform:scale(1.5); z-index:3; position:relative}
</style>"""

ICONS = {
    "home": '<path d="M3 11l9-8 9 8v9a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1z"/>',
    "chart": '<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>',
    "db": '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v6c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 11v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6"/>',
    "bolt": '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>',
    "flow": '<circle cx="5" cy="6" r="2.5"/><circle cx="5" cy="18" r="2.5"/><circle cx="19" cy="12" r="2.5"/><path d="M7.5 6H12c3 0 3 6 4.5 6M7.5 18H12c3 0 3-6 4.5-6"/>',
    "shield": '<path d="M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6z"/><path d="M9 12l2 2 4-4"/>',
    "list": '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
}


# ====================================================================== donnees
def q(sql: str, **params) -> pd.DataFrame:
    return _q(sql, tuple(sorted(params.items())))


@st.cache_data(ttl=3)
def _q(sql: str, params: tuple) -> pd.DataFrame:
    try:
        return read_sql(get_engine(), sql, dict(params))
    except Exception:
        return pd.DataFrame()


@st.cache_resource
def flow_store():
    from shopflow import get_store
    return get_store()


def api_call(method, path, **kw):
    try:
        return requests.request(method, settings.API_BASE_URL.rstrip("/") + path, timeout=2, **kw).json()
    except Exception:
        return None


def num(df, col, default=0):
    return df[col].iloc[0] if len(df) and pd.notna(df[col].iloc[0]) else default


# ====================================================================== composants HTML
def _embed(html: str, height: int, scrolling: bool = False):
    """Affiche un bloc HTML/JS autonome. st.iframe (Streamlit recent) sinon components.html (versions anterieures)."""
    if hasattr(st, "iframe"):
        return st.iframe(html, height=int(height))
    return components.html(html, height=int(height), scrolling=scrolling)


def _js(obj) -> str:
    return json.dumps(obj, default=str).replace("<", "\\u003c")   # jamais de </script> injecte depuis les donnees


def card(col, label, value, sub="", accent="#6366f1"):
    col.markdown(f'<div class="card" style="--ac:{accent}"><div class="lbl">{escape(str(label))}</div><div class="val">{escape(str(value))}</div>'
                 f'<div class="sub">{escape(str(sub))}</div></div>', unsafe_allow_html=True)


def pill(state: str) -> str:
    return f'<span class="pill {state}" style="background:{STATE_COLOR.get(state, "#475569")}">{state}</span>'


KPI_HTML = """<!doctype html><html><head><meta charset="utf-8"><style>
*{box-sizing:border-box} body{margin:0;font-family:Inter,system-ui,'Segoe UI',sans-serif;background:transparent;color:#fff}
#r{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:14px;padding:6px 2px 10px}
.c{--ac:#6366f1;position:relative;overflow:hidden;border-radius:18px;padding:16px 18px 12px;background:rgba(19,26,46,.78);border:1px solid #232c4d;
 backdrop-filter:blur(8px);transition:transform .18s ease,box-shadow .25s,border-color .25s;animation:rise .7s cubic-bezier(.2,.8,.2,1) both;cursor:default;transform-style:preserve-3d}
.c::before{content:"";position:absolute;left:0;right:0;top:0;height:3px;background:linear-gradient(90deg,var(--ac),#22d3ee)}
.c::after{content:"";position:absolute;inset:0;background:radial-gradient(260px circle at var(--mx,50%) var(--my,0%),color-mix(in srgb,var(--ac) 28%,transparent),transparent 60%);opacity:0;transition:opacity .25s}
.c:hover{border-color:var(--ac);box-shadow:0 22px 44px -22px var(--ac)} .c:hover::after{opacity:1}
.l{color:#94a3b8;font-size:11px;text-transform:uppercase;letter-spacing:.1em;font-weight:600;position:relative;z-index:1}
.v{font-size:31px;font-weight:800;letter-spacing:-.02em;line-height:1.2;margin:2px 0;position:relative;z-index:1;font-variant-numeric:tabular-nums}
.s{color:#94a3b8;font-size:12px;min-height:16px;position:relative;z-index:1}
svg{display:block;width:100%;height:30px;margin-top:6px;position:relative;z-index:1;overflow:visible}
.ln{fill:none;stroke:var(--ac);stroke-width:2;stroke-linecap:round;stroke-linejoin:round;stroke-dasharray:1;stroke-dashoffset:1;animation:draw 1.6s .3s ease forwards}
.ar{fill:url(#g);opacity:0;animation:fade 1s 1s forwards}
@keyframes draw{to{stroke-dashoffset:0}} @keyframes fade{to{opacity:.35}}
@keyframes rise{from{opacity:0;transform:translateY(22px) scale(.97)}to{opacity:1;transform:none}}
</style></head><body><div id="r"></div><script>
const items=__DATA__;const root=document.getElementById('r');
const fmt=(it,x)=>{const f=it.fmt||'int';
 if(f==='text')return it.text;
 if(f==='int')return Math.round(x).toLocaleString('fr-FR');
 if(f==='dec1')return x.toLocaleString('fr-FR',{minimumFractionDigits:1,maximumFractionDigits:1});
 if(f==='dec2')return x.toLocaleString('fr-FR',{minimumFractionDigits:2,maximumFractionDigits:2});
 if(f==='pct')return (x*100).toFixed(0)+'%';return String(x);};
items.forEach((it,i)=>{const d=document.createElement('div');d.className='c';d.style.setProperty('--ac',it.accent||'#6366f1');d.style.animationDelay=(i*90)+'ms';
 let sp='';if(it.spark&&it.spark.length>1){const v=it.spark,mn=Math.min(...v),mx=Math.max(...v),rg=(mx-mn)||1;
  const pts=v.map((y,k)=>[k*(100/(v.length-1)),28-((y-mn)/rg)*26]);const dpath=pts.map((p,k)=>(k?'L':'M')+p[0].toFixed(1)+' '+p[1].toFixed(1)).join(' ');
  sp='<svg viewBox="0 0 100 30" preserveAspectRatio="none"><defs><linearGradient id="g'+i+'" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="'+(it.accent||'#6366f1')+'"/><stop offset="1" stop-color="'+(it.accent||'#6366f1')+'" stop-opacity="0"/></linearGradient></defs>'+
  '<path class="ar" style="fill:url(#g'+i+')" d="'+dpath+' L100 30 L0 30 Z"/><path class="ln" pathLength="1" d="'+dpath+'"/></svg>';}
 d.innerHTML='<div class="l">'+it.label+'</div><div class="v">'+(it.fmt==='text'?it.text:'0')+'</div><div class="s">'+(it.sub||'')+'</div>'+sp;root.appendChild(d);
 const ve=d.querySelector('.v');
 if(it.fmt!=='text'){const t0=performance.now()+i*90,dur=1200,tg=Number(it.value)||0;
  const step=n=>{const k=Math.min(Math.max((n-t0)/dur,0),1),e=1-Math.pow(1-k,3);ve.textContent=(it.prefix||'')+fmt(it,tg*e)+(it.suffix||'');if(k<1)requestAnimationFrame(step);};requestAnimationFrame(step);}
 d.addEventListener('mousemove',e=>{const r=d.getBoundingClientRect(),x=(e.clientX-r.left)/r.width,y=(e.clientY-r.top)/r.height;
  d.style.setProperty('--mx',(x*100)+'%');d.style.setProperty('--my',(y*100)+'%');
  d.style.transform='perspective(800px) rotateX('+((.5-y)*8)+'deg) rotateY('+((x-.5)*10)+'deg) translateY(-5px)';});
 d.addEventListener('mouseleave',()=>{d.style.transform='';});});
</script></body></html>"""


def kpi_row(items: list[dict], height: int = 158):
    """Rangee de cartes KPI animees (compteur, sparkline qui se dessine, inclinaison 3D et halo au survol).
    item = {label, value, fmt: int|dec1|dec2|pct|text, text, sub, spark: [..], accent, prefix, suffix}"""
    safe = []
    for it in items:
        it = dict(it)
        it["label"], it["sub"] = escape(str(it.get("label", ""))), escape(str(it.get("sub", "")))
        if it.get("fmt") == "text":
            it["text"] = escape(str(it.get("text", it.get("value", "-"))))
        if "spark" in it and it["spark"] is not None:
            it["spark"] = [float(x) for x in it["spark"] if pd.notna(x)]
        safe.append(it)
    _embed(KPI_HTML.replace("__DATA__", _js(safe)), height)


def hero(title: str, subtitle: str, icon: str = "home"):
    st.markdown(f'<div class="hero"><div class="shine"></div><div class="in"><div class="ico"><svg viewBox="0 0 24 24">{ICONS.get(icon, ICONS["home"])}</svg></div>'
                f'<div><h1>{escape(title)}</h1><p>{escape(subtitle)}</p></div></div></div>', unsafe_allow_html=True)


def feed(events: list[dict], limit: int = 8):
    """Timeline animee des derniers evenements (liste de dicts ts/level/message/task_id/run_id)."""
    rows = []
    for i, e in enumerate(events[:limit]):
        col = LEVEL_COLOR.get(str(e.get("level", "INFO")).upper(), "#22d3ee")
        where = " / ".join(x for x in (str(e.get("run_id") or "").split("__")[-1][:22], e.get("task_id") or "") if x)
        rows.append(f'<div class="it" style="animation-delay:{i * 60}ms"><span class="dot" style="background:{col};box-shadow:0 0 10px {col}"></span>'
                    f'<div><div class="t">{escape(str(e.get("ts", ""))[:19])} &middot; {escape(where)}</div><div class="m">{escape(str(e.get("message", ""))[:140])}</div></div></div>')
    st.markdown('<div class="feed">' + ("".join(rows) or '<div class="t">Aucun evenement.</div>') + "</div>", unsafe_allow_html=True)


def run_strip(runs: list[dict], limit: int = 40):
    sq = "".join(f'<span class="sq" title="{escape(r["run_id"].split("__", 1)[-1])} : {r["state"]}" '
                 f'style="background:{STATE_COLOR.get(r["state"], "#475569")};animation-delay:{i * 18}ms"></span>'
                 for i, r in enumerate(reversed(runs[:limit])))
    st.markdown(f'<div>{sq or "<span class=t>Aucun run.</span>"}</div>', unsafe_allow_html=True)


FLOW_HTML = """<!doctype html><html><head><meta charset="utf-8"><style>
body{margin:0;background:transparent;font-family:Inter,system-ui,sans-serif;color:#fff}
.row{display:flex;align-items:stretch;gap:0;padding:8px 2px}
.st{flex:1;min-width:0;border-radius:16px;padding:14px 14px;background:rgba(19,26,46,.8);border:1px solid #232c4d;position:relative;transition:transform .25s,box-shadow .25s,border-color .25s;animation:rise .7s both}
.st:hover{transform:translateY(-6px);border-color:var(--c);box-shadow:0 18px 36px -18px var(--c)}
.st b{display:block;font-size:14px;color:var(--c)} .st span{display:block;color:#94a3b8;font-size:12px;margin-top:4px;line-height:1.35}
.cn{flex:0 0 46px;position:relative;align-self:center;height:3px;background:#232c4d;overflow:hidden;border-radius:3px}
.cn::after{content:"";position:absolute;top:0;left:-30%;width:30%;height:100%;background:linear-gradient(90deg,transparent,#22d3ee,transparent);animation:go 1.6s linear infinite}
@keyframes go{to{left:110%}} @keyframes rise{from{opacity:0;transform:translateY(18px)}to{opacity:1;transform:none}}
</style></head><body><div class="row">__STAGES__</div></body></html>"""


def flow_strip(stages: list[tuple[str, str, str]], height: int = 108):
    """Bandeau de flux de donnees : etapes + connecteurs animes (une impulsion lumineuse circule)."""
    parts = []
    for i, (title, sub, color) in enumerate(stages):
        if i:
            parts.append('<div class="cn"></div>')
        parts.append(f'<div class="st" style="--c:{color};animation-delay:{i * 110}ms"><b>{escape(title)}</b><span>{escape(sub)}</span></div>')
    _embed(FLOW_HTML.replace("__STAGES__", "".join(parts)), height)


DAG_HTML = """<!doctype html><html><head><meta charset="utf-8"><style>
body{margin:0;background:transparent;font-family:Inter,system-ui,sans-serif;overflow-x:auto}
svg{display:block}
.n rect{transition:transform .2s,filter .2s;cursor:pointer;transform-box:fill-box;transform-origin:center}
.n:hover rect{transform:scale(1.06);filter:brightness(1.2) drop-shadow(0 8px 14px #000a)}
.n text{pointer-events:none}
.e{fill:none;stroke:#475569;stroke-width:2}
.e.act{stroke:#f59e0b;stroke-dasharray:7 6;animation:dash .8s linear infinite}
.e.ok{stroke:#22c55e88}
.n.running rect{animation:glow 1.5s ease-in-out infinite}
@keyframes dash{to{stroke-dashoffset:-26}} @keyframes glow{50%{filter:drop-shadow(0 0 12px #f59e0b)}}
#tip{position:fixed;display:none;pointer-events:none;background:#0b1020f2;border:1px solid #4f46e5;border-radius:12px;padding:10px 12px;color:#e5e7eb;font-size:12px;max-width:300px;box-shadow:0 14px 30px #000a;z-index:9}
#tip b{color:#fff;font-size:13px} #tip div{margin-top:3px;color:#94a3b8;word-break:break-word}
.fi{animation:fi .6s both} @keyframes fi{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:none}}
</style></head><body><div id="tip"></div>__SVG__<script>
const info=__INFO__;const tip=document.getElementById('tip');
document.querySelectorAll('.n').forEach(n=>{const d=info[n.dataset.id];
 n.addEventListener('mousemove',e=>{tip.style.display='block';tip.style.left=Math.min(e.clientX+14,window.innerWidth-310)+'px';tip.style.top=(e.clientY+14)+'px';
  tip.innerHTML='<b>'+n.dataset.id+'</b>'+Object.entries(d).filter(([k,v])=>v!==null&&v!=='').map(([k,v])=>'<div>'+k+' : '+String(v).replace(/</g,'&lt;')+'</div>').join('');});
 n.addEventListener('mouseleave',()=>tip.style.display='none');});
</script></body></html>"""


def dag_view(dag, tis: list[dict] | None = None):
    """Graphe du DAG en SVG anime : noeuds colores par etat, aretes pulsees vers les taches en cours, infobulle au survol."""
    tis = {t["task_id"]: t for t in (tis or [])}
    lv = dag.levels()
    cols: dict[int, list[str]] = {}
    for t, l in lv.items():
        cols.setdefault(l, []).append(t)
    W, H, GX, GY, PAD = 196, 58, 84, 24, 16
    maxn = max(len(v) for v in cols.values())
    pos = {}
    for l, ts in cols.items():
        off = (maxn - len(ts)) * (H + GY) / 2
        for i, t in enumerate(ts):
            pos[t] = (PAD + l * (W + GX), PAD + off + i * (H + GY))
    width, height = PAD * 2 + len(cols) * W + (len(cols) - 1) * GX, PAD * 2 + maxn * H + (maxn - 1) * GY
    parts = [f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}">']
    for u, v in dag.edges():
        (x1, y1), (x2, y2) = pos[u], pos[v]
        x1, y1, x2, y2 = x1 + W, y1 + H / 2, x2, y2 + H / 2
        cls = "act" if tis.get(v, {}).get("state") in ("running", "up_for_retry") else ("ok" if tis.get(v, {}).get("state") == "success" else "")
        parts.append(f'<path class="e {cls}" d="M{x1} {y1} C{x1 + 44} {y1},{x2 - 44} {y2},{x2} {y2}"/>')
    info = {}
    for i, (t, (x, y)) in enumerate(pos.items()):
        ti = tis.get(t, {})
        st_ = ti.get("state") or "queued"
        c = STATE_COLOR.get(st_, "#334155")
        dur = f" - {ti['duration_s']:.1f}s" if ti.get("duration_s") else ""
        parts.append(f'<g class="n fi {st_}" data-id="{escape(t)}" style="animation-delay:{i * 70}ms"><rect x="{x}" y="{y}" width="{W}" height="{H}" rx="15" '
                     f'fill="{c}" fill-opacity=".92" stroke="#ffffff33"/><text x="{x + 16}" y="{y + 25}" fill="#fff" font-size="13.5" font-weight="700">{escape(t)}</text>'
                     f'<text x="{x + 16}" y="{y + 44}" fill="#ffffffcc" font-size="11.5">{escape(st_ + dur)}</text></g>')
        info[t] = {"etat": st_, "tentative": ti.get("attempt"), "duree_s": ti.get("duration_s"),
                   "resultat": ti.get("result"), "erreur": ti.get("error")}
    parts.append("</svg>")
    _embed(DAG_HTML.replace("__SVG__", "".join(parts)).replace("__INFO__", _js(info)), int(height) + 16, scrolling=True)


# ====================================================================== graphiques (hover, degrades, arrondis)
def _grad(c1, c2, vertical=True, a1=1.0, a2=1.0):
    return alt.Gradient(gradient="linear", stops=[alt.GradientStop(color=c1, offset=0), alt.GradientStop(color=c2, offset=1)],
                        x1=1 if vertical else 0, x2=1 if vertical else 1, y1=1 if vertical else 1, y2=0 if vertical else 1)


def bars(df, x, y, *, color=PALETTE[0], color2=PALETTE[1], title="", height=300, horizontal=False, sort=None, tooltip=None, x_title=None, y_title=None):
    cat, val = (y, x) if horizontal else (x, y)
    hover = alt.selection_point(on="mouseover", fields=[cat], empty=False, clear="mouseout")
    mark = alt.Chart(df).mark_bar(cornerRadiusTopLeft=7, cornerRadiusTopRight=7, cornerRadiusBottomRight=7 if horizontal else 0,
                                  cornerRadiusBottomLeft=7 if horizontal else 0, color=_grad(color, color2, vertical=not horizontal))
    enc = dict(opacity=alt.condition(hover, alt.value(1), alt.value(.74)), tooltip=tooltip or [cat, val])
    if horizontal:
        enc.update(y=alt.Y(f"{cat}:N", sort=sort or "-x", title=y_title), x=alt.X(f"{val}:Q", title=x_title))
    else:
        enc.update(x=alt.X(f"{cat}:N", sort=sort, title=x_title, axis=alt.Axis(labelAngle=-30)), y=alt.Y(f"{val}:Q", title=y_title))
    return mark.encode(**enc).add_params(hover).properties(height=height, title=title)


def area(df, x, y, *, color=PALETTE[0], title="", height=300, fmt=None, tooltip=None, color_field=None, y_title=None):
    """Courbe lissee + degrade + point et ligne de reperage qui suivent la souris."""
    nearest = alt.selection_point(nearest=True, on="mouseover", fields=[x], empty=False, clear="mouseout")
    yenc = alt.Y(f"{y}:Q", title=y_title or y, axis=alt.Axis(format=fmt) if fmt else alt.Axis())
    base = alt.Chart(df).encode(x=alt.X(f"{x}:N", title=None, axis=alt.Axis(labelAngle=-30)), y=yenc, tooltip=tooltip or [x, y])
    if color_field:
        base = base.encode(color=alt.Color(f"{color_field}:N", scale=alt.Scale(range=PALETTE), legend=alt.Legend(orient="top", title=None)))
        line = base.mark_line(interpolate="monotone", strokeWidth=3.2)
        pts = base.mark_point(size=110, filled=True).encode(opacity=alt.condition(nearest, alt.value(1), alt.value(0)))
        layers = [line, base.mark_point().encode(opacity=alt.value(0)).add_params(nearest), pts]
    else:
        line = base.mark_line(interpolate="monotone", strokeWidth=3.2, color=color)
        fill = base.mark_area(interpolate="monotone", color=alt.Gradient(gradient="linear", stops=[alt.GradientStop(color=color + "cc", offset=0), alt.GradientStop(color=color + "00", offset=1)],
                                                                            x1=1, x2=1, y1=0, y2=1))
        pts = base.mark_point(size=120, filled=True, color="#fff", stroke=color, strokeWidth=3).encode(opacity=alt.condition(nearest, alt.value(1), alt.value(0)))
        rule = base.mark_rule(color="#64748b", strokeDash=[4, 4]).encode(opacity=alt.condition(nearest, alt.value(.8), alt.value(0)))
        layers = [fill, line, base.mark_point().encode(opacity=alt.value(0)).add_params(nearest), rule, pts]
    return alt.layer(*layers).properties(height=height, title=title)


def donut(df, theta, cat, *, title="", height=280):
    hover = alt.selection_point(on="mouseover", fields=[cat], empty=False, clear="mouseout")
    return (alt.Chart(df).mark_arc(innerRadius=68, cornerRadius=7, padAngle=.025, stroke="#0a0f1f", strokeWidth=2)
            .encode(theta=f"{theta}:Q", color=alt.Color(f"{cat}:N", scale=alt.Scale(range=PALETTE), legend=alt.Legend(orient="right", title=None)),
                    opacity=alt.condition(hover, alt.value(1), alt.value(.72)), tooltip=[cat, theta])
            .add_params(hover).properties(height=height, title=title))


def chart(c):
    st.altair_chart(c.configure_view(strokeWidth=0).configure(background="transparent", font="Inter")
                    .configure_axis(labelColor="#94a3b8", titleColor="#94a3b8", gridColor="#1d2547", domainColor="#232c4d", tickColor="#232c4d")
                    .configure_legend(labelColor="#cbd5e1", titleColor="#94a3b8").configure_title(color="#e5e7eb", fontSize=15, anchor="start", font="Inter"),
                    width="stretch")


# ====================================================================== en-tete de page
def setup(title: str, subtitle: str, icon: str = "home"):
    st.set_page_config(page_title=f"ShopPulse - {title}", page_icon=":shopping_trolley:", layout="wide")
    st.markdown(CSS, unsafe_allow_html=True)
    health = api_call("GET", "/api/v1/health")
    db_ok = not q("SELECT COUNT(*) AS n FROM ops_watermarks").empty
    beat = None
    try:
        beat = flow_store().last_beat()
    except Exception:
        pass
    sched_ok = bool(beat and (datetime.now() - beat).total_seconds() < 10)
    chips = [("PostgreSQL" if db_ok else "Base indisponible (init-db ?)", db_ok),
             (f"API REST {'en ligne' if health else 'hors ligne'}", bool(health)),
             (f"Scheduler ShopFlow {'actif' if sched_ok else 'arrete'}", sched_ok)]
    hero(title, subtitle, icon)
    st.markdown('<div class="chips">' + "".join(f'<span class="chip {"ok" if ok else "ko"}" style="animation-delay:{i * 90}ms"><span class="dot"></span>{escape(t)}</span>'
                                                for i, (t, ok) in enumerate(chips)) + "</div>", unsafe_allow_html=True)
    st.sidebar.caption("ShopPulse v2 - ShopFlow orchestrator")
    return health
