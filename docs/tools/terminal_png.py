"""Renders docs/images/quickstart.png from a REAL quickstart session (nothing typed by hand).

1. Run the quickstart (examples/quickstart) and save what the README's commands print, commands included, to
   docs/data/quickstart.txt: the curl call, `stream get`, and `docker compose logs connector`.
2. uv run --with playwright==1.58.0 python docs/tools/terminal_png.py docs/data/quickstart.txt docs/images/quickstart.png
   (first use: uv run --with playwright==1.58.0 playwright install chromium)
Then update the image's alt text in README.md if what it shows changed.
"""
import html
import pathlib
import sys

from playwright.sync_api import sync_playwright

src, out = pathlib.Path(sys.argv[1]), sys.argv[2]
lines = src.read_text().rstrip().split("\n")

# A pane starts at each of these commands; the TOKEN line belongs to the first.
STARTS = [("$ TOKEN=", "send two records"), ("$ docker compose run", "read record 2 back from the stream"), ("$ docker compose logs", "connector log")]
panes, current = [], None
for line in lines:
    for prefix, title in STARTS:
        if line.startswith(prefix):
            current = [title, []]
            panes.append(current)
    if current is None:
        raise SystemExit(f"{src}: does not start with a known command")
    current[1].append(line)


def block(title, body):
    text = "\n".join(body).rstrip()
    shown = "\n".join(f"<i>{html.escape(l)}</i>" if l.startswith("$ ") or l.startswith("    --") else html.escape(l) for l in text.split("\n"))
    return (f'<div class="pane"><div class="bar"><span></span><span></span><span></span><b>{html.escape(title)}</b></div>'
            f'<pre>{shown}</pre></div>')


page = f"""<html><head><style>
body{{margin:0;background:#ffffff;font-family:'DejaVu Sans Mono',monospace;padding:24px;width:1392px}}
.pane{{background:#16181d;border-radius:10px;margin-bottom:16px;overflow:hidden}}
.bar{{background:#23262d;padding:9px 12px;display:flex;gap:7px;align-items:center}}
.bar span{{width:11px;height:11px;border-radius:50%;background:#3a3e47}}
.bar b{{color:#9aa0aa;font-weight:400;font-size:13px;margin-left:8px;font-family:'DejaVu Sans',sans-serif}}
pre{{margin:0;padding:14px 16px;color:#e8e8e8;font-size:14px;line-height:1.5;white-space:pre-wrap}}
i{{color:#7fb3ff;font-style:normal}}
</style></head><body>
{"".join(block(t, b) for t, b in panes)}
</body></html>"""
tmp = pathlib.Path(out).resolve().with_suffix(".html")
tmp.write_text(page)
with sync_playwright() as p:
    browser = p.chromium.launch()
    pg = browser.new_page(viewport={"width": 1440, "height": 400}, device_scale_factor=1)
    pg.goto(tmp.as_uri())
    pg.screenshot(path=out, full_page=True)
    browser.close()
tmp.unlink()
print(out)
