"""Planification ecrite a la main : cron 5 champs, @hourly/@daily/@weekly/@monthly et @every <n>s|m|h."""
from __future__ import annotations

import re
from datetime import datetime, timedelta

ALIASES = {"@hourly": "0 * * * *", "@daily": "0 0 * * *", "@weekly": "0 0 * * 0", "@monthly": "0 0 1 * *", "@yearly": "0 0 1 1 *"}


def _field(txt: str, lo: int, hi: int) -> set[int]:
    out: set[int] = set()
    for part in txt.split(","):
        step = 1
        if "/" in part:
            part, s = part.split("/")
            step = int(s)
        if part in ("*", ""):
            a, b = lo, hi
        elif "-" in part:
            a, b = (int(x) for x in part.split("-"))
        else:
            a = int(part)
            b = hi if step > 1 else a
        out.update(range(a, b + 1, step))
    bad = [v for v in out if v < lo or v > hi]
    if bad:
        raise ValueError(f"valeurs hors limites {bad} pour le champ '{txt}' ({lo}-{hi})")
    return out


class Schedule:
    def __init__(self, expr: str):
        self.expr = expr.strip()
        self.interval = None
        m = re.fullmatch(r"@every\s+(\d+)\s*([smh])", self.expr)
        if m:
            self.interval = int(m.group(1)) * {"s": 1, "m": 60, "h": 3600}[m.group(2)]
            return
        parts = ALIASES.get(self.expr, self.expr).split()
        if len(parts) != 5:
            raise ValueError(f"expression de planification invalide : '{expr}'")
        self.minutes, self.hours = _field(parts[0], 0, 59), _field(parts[1], 0, 23)
        self.doms, self.months = _field(parts[2], 1, 31), _field(parts[3], 1, 12)
        self.dows = {d % 7 for d in _field(parts[4], 0, 7)}
        self.dom_star, self.dow_star = parts[2] == "*", parts[4] == "*"

    def _day_ok(self, t: datetime) -> bool:
        dom, dow = t.day in self.doms, ((t.weekday() + 1) % 7) in self.dows
        if not self.dom_star and not self.dow_star:
            return dom or dow
        return dom and dow

    def next_after(self, dt: datetime) -> datetime:
        if self.interval:
            return dt + timedelta(seconds=self.interval)
        t = dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
        for _ in range(200_000):
            if t.month not in self.months:
                t = (t.replace(day=1) + timedelta(days=32)).replace(day=1, hour=0, minute=0)
            elif not self._day_ok(t):
                t = (t + timedelta(days=1)).replace(hour=0, minute=0)
            elif t.hour not in self.hours:
                t = (t + timedelta(hours=1)).replace(minute=0)
            elif t.minute not in self.minutes:
                t += timedelta(minutes=1)
            else:
                return t
        raise ValueError(f"aucune prochaine echeance pour '{self.expr}'")
