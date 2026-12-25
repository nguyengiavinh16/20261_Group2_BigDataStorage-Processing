"""Assemble the CryptoGuard terminal into one HTML file (data embedded, works offline).

    python serving/terminal/build.py [out.html]      # default: serving/terminal/dist/index.html

The serving image runs this at build time; cg-api serves the result at /terminal/.
"""

import base64
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE / "src"


def build(out: Path) -> int:
    read = lambda name: (SRC / name).read_text(encoding="utf-8")  # noqa: E731
    core = "\n".join(
        line for line in read("core.js").splitlines() if not line.startswith("if (typeof module")
    )
    data = base64.b64encode((SRC / "data.json.gz").read_bytes()).decode()
    page = (
        read("page.html")
        .replace("/*CSS*/", read("style.css"))
        .replace("/*JS*/", core + "\n" + read("app.js"))
        .replace("/*DATA*/", data)
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page, encoding="utf-8", newline="\n")
    return len(page)


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE / "dist" / "index.html"
    print(target, build(target) // 1024, "KB")
