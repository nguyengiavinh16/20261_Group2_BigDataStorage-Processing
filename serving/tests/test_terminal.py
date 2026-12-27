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


def test_site_root_opens_the_terminal_when_it_is_built(tmp_path):
    from cg_serving import api

    assert api.home_page(tmp_path) == "/terminal/"
    assert api.home_page(tmp_path / "missing") == "/docs"


def test_old_dashboard_links_open_the_home_page():
    from fastapi.testclient import TestClient

    from cg_serving import api

    client = TestClient(api.app)
    for path in ("/", "/ui", "/ui/", "/ui/index.html"):
        response = client.get(path, follow_redirects=False)
        assert response.status_code == 307, path
        assert response.headers["location"] == api.home_page()
