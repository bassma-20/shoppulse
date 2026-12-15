import logging
import sys

from . import config

_done = False


def get_logger(name: str = "shopflow") -> logging.Logger:
    global _done
    root = logging.getLogger("shopflow")
    if not _done:
        root.setLevel("INFO")
        root.propagate = False
        fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | shopflow | %(message)s")
        for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(config.log_dir() / "shopflow.log", encoding="utf-8")):
            h.setFormatter(fmt)
            root.addHandler(h)
        _done = True
    return logging.getLogger(name)
