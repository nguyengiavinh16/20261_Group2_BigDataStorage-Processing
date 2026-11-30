"""Make helpers in this folder importable (`from fakes import FakeDB`) under pytest's importlib mode."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
