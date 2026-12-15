"""API REST simulee (Flask) : taux de change BRL->EUR + injection de pannes pour demontrer Retry/Timeout.

Lancement : python -m shoppulse api      (http://127.0.0.1:8000)
Endpoints :
  GET  /api/v1/health
  GET  /api/v1/fx-rates?start=YYYY-MM-DD&end=YYYY-MM-DD&base=BRL&quote=EUR
  POST /api/v1/_admin/fault   {"mode": "off" | "fail_n" | "fail_always" | "slow", "n": 2, "seconds": 5}
"""
from __future__ import annotations

import math
import time
from datetime import date, timedelta

from flask import Flask, jsonify, request

STATE = {"mode": "off", "n": 0, "seconds": 0.0, "calls": 0}


def _rate(d: date) -> float:
    return round(0.285 + 0.015 * math.sin(d.toordinal() / 20.0), 5)  # deterministe (idempotence)


def create_app() -> Flask:
    app = Flask(__name__)

    @app.get("/api/v1/health")
    def health():
        return jsonify(status="ok", calls=STATE["calls"], fault=STATE["mode"])

    @app.post("/api/v1/_admin/fault")
    def set_fault():
        body = request.get_json(silent=True) or {}
        STATE.update(mode=body.get("mode", "off"), n=int(body.get("n", 0)), seconds=float(body.get("seconds", 0)))
        if body.get("reset_calls", True):
            STATE["calls"] = 0
        return jsonify(STATE)

    @app.get("/api/v1/fx-rates")
    def fx_rates():
        STATE["calls"] += 1
        if STATE["mode"] == "fail_always" or (STATE["mode"] == "fail_n" and STATE["n"] > 0):
            if STATE["mode"] == "fail_n":
                STATE["n"] -= 1
            return jsonify(error="service indisponible (panne simulee)"), 503
        if STATE["mode"] == "slow":
            time.sleep(STATE["seconds"])
        try:
            start = date.fromisoformat(request.args["start"])
            end = date.fromisoformat(request.args["end"])
        except (KeyError, ValueError):
            return jsonify(error="parametres start/end (YYYY-MM-DD) requis"), 400
        if end < start or (end - start).days > 4000:
            return jsonify(error="intervalle invalide"), 400
        base, quote = request.args.get("base", "BRL"), request.args.get("quote", "EUR")
        rates = [{"date": (start + timedelta(days=i)).isoformat(), "rate": _rate(start + timedelta(days=i))}
                 for i in range((end - start).days + 1)]
        return jsonify(base=base, quote=quote, rates=rates)

    return app


def run(host: str = "127.0.0.1", port: int = 8000) -> None:
    create_app().run(host=host, port=port, debug=False, threaded=True)
