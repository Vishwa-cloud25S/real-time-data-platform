"""Test setup: make the project's packages importable without installation."""
from __future__ import annotations

import importlib.util
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

for _sub in ("spark-pipeline", "api"):
    _p = str(ROOT / _sub)
    if _p not in sys.path:
        sys.path.insert(0, _p)


def load_generator_module():
    """Import event-generator/generator.py (dashed dir name -> manual load)."""
    path = ROOT / "event-generator" / "generator.py"
    spec = importlib.util.spec_from_file_location("event_generator", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod
