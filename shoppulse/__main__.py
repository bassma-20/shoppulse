"""Interface en ligne de commande : python -m shoppulse <commande> [options]"""
from __future__ import annotations

import argparse
import json
import sys


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="shoppulse", description="ShopPulse - pipeline Data Engineering e-commerce")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("init-db", help="cree les bases et les tables"); s.add_argument("--reset", action="store_true")
    sub.add_parser("check-data", help="verifie les fichiers Olist (presence, colonnes, couverture)")
    s = sub.add_parser("make-flat", help="genere le fichier plat des paiements"); s.add_argument("--overwrite", action="store_true")
    s = sub.add_parser("seed-source", help="alimente la base SQL source (stock)"); s.add_argument("--touch", type=int, default=0, help="modifie N lignes de stock apres le seed")
    for name, hlp in (("batch", "execute le pipeline batch sur une fenetre"), ("backfill", "rejoue l'historique mois par mois")):
        s = sub.add_parser(name, help=hlp)
        s.add_argument("--start"); s.add_argument("--end"); s.add_argument("--force", action="store_true")
        s.add_argument("--tag", default="")
    s = sub.add_parser("produce", help="producteur de flux simule")
    s.add_argument("--limit", type=int, default=1000); s.add_argument("--rate", type=float, default=0.0)
    s.add_argument("--dup-rate", type=float, default=0.0); s.add_argument("--reset", action="store_true")
    s = sub.add_parser("consume", help="consommateur de flux (micro-lots)")
    s.add_argument("--batch-size", type=int, default=100); s.add_argument("--idle-timeout", type=float, default=3.0)
    s.add_argument("--forever", action="store_true")
    s = sub.add_parser("api", help="lance l'API REST simulee"); s.add_argument("--host", default="127.0.0.1"); s.add_argument("--port", type=int, default=8000)

    a = p.parse_args(argv)

    if a.cmd == "init-db":
        from .init_db import init; init(a.reset)
    elif a.cmd == "check-data":
        from .data_check import check_files
        return 1 if check_files()["blocking"] else 0
    elif a.cmd == "make-flat":
        from .ingestion.flat_ingest import make_flat_file; print(make_flat_file(a.overwrite), "lignes dans le fichier plat")
    elif a.cmd == "seed-source":
        from .ingestion.sql_ingest import seed_source, touch_source
        print(seed_source(), "lignes de stock dans la base source")
        if a.touch:
            print("modifie :", touch_source(a.touch))
    elif a.cmd == "batch":
        from .pipeline import run_batch
        try:
            print(json.dumps(run_batch(a.start, a.end, force=a.force, tag=a.tag), indent=2, default=str))
        except Exception as exc:
            print("ECHEC :", exc, "\n-> relancez la meme commande : la reprise ne rejoue que les taches non reussies.")
            return 1
    elif a.cmd == "backfill":
        from .pipeline import backfill
        from . import settings
        for r in backfill(a.start or settings.DEFAULT_START, a.end or settings.DEFAULT_END, force=a.force, tag=a.tag):
            print(r["window"], r["status"], r.get("error", ""))
    elif a.cmd == "produce":
        from .streaming import consumer, producer
        if a.reset:
            consumer.reset_stream()
        print(producer.produce(a.limit, a.rate, a.dup_rate), "lignes ecrites")
    elif a.cmd == "consume":
        from .streaming.consumer import consume
        print(consume(a.batch_size, None if a.forever else a.idle_timeout))
    elif a.cmd == "api":
        from .api.mock_api import run; run(a.host, a.port)
    return 0


if __name__ == "__main__":
    sys.exit(main())
