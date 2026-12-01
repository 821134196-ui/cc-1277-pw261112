"""Pytest bootstrap: make the flat-layout ``dualstack_layer`` package importable
when pytest collects ``tests/`` without installing the project.

``python3 -m unittest discover -s tests`` already puts the repository root on
``sys.path`` (``-m`` adds the current directory); this file covers plain
``pytest`` invocation as well.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
