"""CLI ShopFlow :  python -m shopflow <commande>
  list | graph <dag> | run <dag> | backfill <dag> | status [dag] | scheduler | pause <dag> | unpause <dag>"""
from __future__ import annotations

import argparse
import sys

from .backfill import backfill
from .dag import get_dag, load_dags
from .engine import Engine
from .scheduler import Scheduler
from .store import get_store


def _params(pairs):
    return dict(p.split("=", 1) for p in (pairs or []))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="shopflow", description="ShopFlow - orchestrateur de workflows maison")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    s = sub.add_parser("graph"); s.add_argument("dag")
    s = sub.add_parser("run"); s.add_argument("dag"); s.add_argument("--start"); s.add_argument("--end"); s.add_argument("--key")
    s.add_argument("--force", action="store_true"); s.add_argument("--only", nargs="*"); s.add_argument("--param", action="append")
    s = sub.add_parser("backfill"); s.add_argument("dag"); s.add_argument("--start", required=True); s.add_argument("--end", required=True)
    s.add_argument("--force", action="store_true"); s.add_argument("--tag", default="")
    s = sub.add_parser("status"); s.add_argument("dag", nargs="?"); s.add_argument("--limit", type=int, default=10)
    s = sub.add_parser("scheduler"); s.add_argument("--duration", type=float, default=0)
    for n in ("pause", "unpause"):
        s = sub.add_parser(n); s.add_argument("dag")
    a = ap.parse_args(argv)

    load_dags()
    store = get_store()
    eng = Engine(store)
    if a.cmd == "list":
        for d in load_dags().values():
            print(f"{d.dag_id:<24} schedule={d.schedule or 'manuel':<14} partition={d.partition:<6} taches={len(d.tasks)}  "
                  f"{'[PAUSE]' if store.is_paused(d.dag_id) else ''}")
    elif a.cmd == "graph":
        d = get_dag(a.dag)
        by = {}
        for t, l in d.levels().items():
            by.setdefault(l, []).append(t)
        for l in sorted(by):
            print(f"niveau {l} (en parallele) : " + ", ".join(by[l]))
        print("dependances :", ", ".join(f"{u}->{t}" for u, t in d.edges()))
    elif a.cmd == "run":
        d = get_dag(a.dag)
        params = _params(a.param)
        if a.start and a.end:
            params.update(start=a.start, end=a.end)
        key = a.key or (f"{a.start}_{a.end}" if a.start and a.end else None)
        r = eng.run(d, params, key, force=a.force, only=a.only)
        print(r["run_id"], r["state"], r["tasks"])
        return 0 if r["state"] in ("success", "skipped") else 1
    elif a.cmd == "backfill":
        for r in backfill(eng, get_dag(a.dag), a.start, a.end, force=a.force, tag=a.tag):
            print(r["window"], r["state"])
    elif a.cmd == "status":
        for r in store.list_runs(a.dag, a.limit):
            tis = store.list_tis(r["run_id"])
            print(f"{r['run_id']:<56} {r['state']:<9} " + " ".join(f"{t['task_id']}={t['state']}" for t in tis))
    elif a.cmd == "scheduler":
        Scheduler(eng, list(load_dags().values())).run_forever(a.duration)
    elif a.cmd in ("pause", "unpause"):
        store.set_paused(a.dag, a.cmd == "pause"); print(a.dag, "->", a.cmd)
    return 0


if __name__ == "__main__":
    sys.exit(main())
