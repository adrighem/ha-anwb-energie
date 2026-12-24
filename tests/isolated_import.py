"""Import integration modules that do not need Home Assistant.

A stand-in parent package keeps the integration's ``__init__`` from running
while relative imports between the modules keep working.
"""

import importlib
import sys
import types
from pathlib import Path

_PACKAGE = "anwb_isolated"
_PATH = Path(__file__).parents[1] / "custom_components" / "anwb_energie_account"


def load_integration_module(name: str) -> types.ModuleType:
    """Return the integration module ``name`` without Home Assistant."""
    if _PACKAGE not in sys.modules:
        package = types.ModuleType(_PACKAGE)
        package.__path__ = [str(_PATH)]
        sys.modules[_PACKAGE] = package
    return importlib.import_module(f"{_PACKAGE}.{name}")
