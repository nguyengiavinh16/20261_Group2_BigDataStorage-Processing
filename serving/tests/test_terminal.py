"""The terminal page builds into one HTML file with its data, and cg-api can serve it."""

import base64
import gzip
import importlib.util
import json
from pathlib import Path

TERMINAL = Path(__file__).resolve().parents[1] / "terminal"


def load_build():
    spec = importlib.util.spec_from_file_location("terminal_build", TERMINAL / "build.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_build_embeds_page_code_and_data(tmp_path):
    out = tmp_path / "index.html"
    load_build().build(out)
    html = out.read_text(encoding="utf-8")
    assert "/*CSS*/" not in html and "/*JS*/" not in html and "/*DATA*/" not in html
    assert "function contextVector" in html and "function drawModel" in html
    blob = html.split('id="data">', 1)[1].split("</script>", 1)[0].strip()
    data = json.loads(gzip.decompress(base64.b64decode(blob)))
    assert data["model"]["name"] == "cg-pump-model-gold" and len(data["feat"]) == 18
    assert data["res"]["model"]["detected"] <= data["res"]["model"]["events"]
