"""Console server: static page + JSON API, standard library only.

    python -m noc.serve            # http://127.0.0.1:8000

Endpoints (all accept ?run=<tag>, default "baseline"):
    GET /api/runs                  runs found under out/ and their answers
    GET /api/summary               answers, pipeline stats, windows, network traffic
    GET /api/incidents[?planned=0|1]
    GET /api/sleeping
    GET /api/heatmap               480 x 576 status / traffic / PRB grid
    GET /api/cell/<cell_id>        one cell's full timeline plus its incidents

Every JSON document carries the top-level field "handover_ref" (output contract).
"""
from __future__ import annotations

import argparse
import json
import mimetypes
import re
from functools import lru_cache
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

HANDOVER_REF = "NOC-1746"
ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"
RUN_RE = re.compile(r"^[A-Za-z0-9_-]{1,40}$")


class Store:
    """Reads pipeline output from out/<run>/, re-reading when the files change."""

    def __init__(self, out_dir: Path) -> None:
        self.out = out_dir

    def runs(self) -> list[str]:
        if not self.out.exists():
            return []
        names = [p.name for p in self.out.iterdir() if (p / "report.json").exists()]
        return sorted(names, key=lambda n: (n != "baseline", n))

    def _path(self, run: str, name: str) -> Path:
        if not RUN_RE.match(run):
            raise KeyError(run)
        p = self.out / run / name
        if not p.exists():
            raise KeyError(run)
        return p

    def report(self, run: str) -> dict:
        p = self._path(run, "report.json")
        return _load(str(p), p.stat().st_mtime)

    def timeline(self, run: str) -> dict:
        p = self._path(run, "timeline.json")
        return _load(str(p), p.stat().st_mtime)


@lru_cache(maxsize=16)
def _load(path: str, _mtime: float) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def api(store: Store, path: str, query: dict[str, list[str]]) -> tuple[int, dict]:
    run = query.get("run", ["baseline"])[0]
    try:
        if path == "/api/runs":
            return 200, {"runs": [{"run": r, "answers": store.report(r)["answers"],
                                   "config": store.report(r)["config"]} for r in store.runs()]}
        rep = store.report(run)
        if path == "/api/summary":
            return 200, {"run": run, "answers": rep["answers"], "stats": rep["stats"],
                         "metrics": rep.get("metrics"), "config": rep["config"],
                         "windows": rep["windows"], "network_gb": rep["network_gb"],
                         "counts": {"incidents": len(rep["incidents"]),
                                    "unplanned": sum(not i["planned"] for i in rep["incidents"]),
                                    "planned": sum(i["planned"] for i in rep["incidents"]),
                                    "sleeping": len(rep["sleeping"])}}
        if path == "/api/incidents":
            items = rep["incidents"]
            if "planned" in query:
                want = query["planned"][0] in ("1", "true", "yes")
                items = [i for i in items if i["planned"] == want]
            return 200, {"run": run, "count": len(items), "incidents": items}
        if path == "/api/sleeping":
            return 200, {"run": run, "count": len(rep["sleeping"]), "sleeping": rep["sleeping"]}
        if path == "/api/heatmap":
            return 200, {"run": run, **store.timeline(run)}
        if path.startswith("/api/cell/"):
            cid = path.rsplit("/", 1)[-1]
            tl = store.timeline(run)
            ids = [c["id"] for c in tl["cells"]]
            if cid not in ids:
                return 404, {"error": f"unknown cell {cid}"}
            k = ids.index(cid)
            return 200, {
                "run": run, "cell": tl["cells"][k],
                "feed_start": tl["feed_start"], "interval_sec": tl["interval_sec"],
                "status": tl["status"][k], "traffic_mb": tl["traffic_mb"][k],
                "prb": tl["prb"][k], "users": tl["users"][k],
                "incidents": [i for i in rep["incidents"] if cid in i["cells"]],
                "sleeping": next((s for s in rep["sleeping"] if s["cell_id"] == cid), None),
            }
    except KeyError:
        return 404, {"error": f"no pipeline output for run '{run}'. "
                              f"Run: python -m noc.pipeline --tag {run}"}
    return 404, {"error": f"unknown endpoint {path}"}


def make_handler(store: Store):
    class Handler(BaseHTTPRequestHandler):
        server_version = "noc-console/1.0"

        def log_message(self, fmt, *args):  # quieter console
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, code: int, payload: dict) -> None:
            doc = {"handover_ref": HANDOVER_REF, **payload}
            self._send(code, json.dumps(doc, separators=(",", ":")).encode(),
                       "application/json; charset=utf-8")

        def do_GET(self) -> None:  # noqa: N802
            u = urlparse(self.path)
            if u.path.startswith("/api/"):
                try:
                    code, payload = api(store, u.path, parse_qs(u.query))
                except Exception as exc:  # never leak a stack trace as HTML
                    code, payload = 500, {"error": str(exc)}
                return self._json(code, payload)
            rel = "index.html" if u.path in ("/", "") else u.path.lstrip("/")
            f = (WEB / rel).resolve()
            if WEB not in f.parents or not f.is_file():
                return self._send(404, b"not found", "text/plain")
            ctype = mimetypes.guess_type(f.name)[0] or "application/octet-stream"
            self._send(200, f.read_bytes(), ctype)

    return Handler


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--out", type=Path, default=ROOT / "out")
    a = ap.parse_args()
    srv = ThreadingHTTPServer((a.host, a.port), make_handler(Store(a.out)))
    print(f"NOC console on http://{a.host}:{a.port}  (Ctrl+C to stop)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
